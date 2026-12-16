package ru.quipy.payments.logic

import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.module.kotlin.registerKotlinModule
import io.prometheus.metrics.core.metrics.Summary
import okhttp3.Call
import okhttp3.EventListener
import okhttp3.OkHttpClient
import okhttp3.Request
import okhttp3.RequestBody
import okhttp3.Response
import org.slf4j.LoggerFactory
import ru.quipy.common.utils.LeakingBucketRateLimiter
import ru.quipy.core.EventSourcingService
import ru.quipy.payments.api.PaymentAggregate
import java.io.IOException
import java.time.Duration
import java.util.*
import java.util.concurrent.TimeUnit
import kotlin.math.ceil


// Advice: always treat time as a Duration
class PaymentExternalSystemAdapterImpl(
    private val properties: PaymentAccountProperties,
    private val paymentESService: EventSourcingService<UUID, PaymentAggregate, PaymentAggregateState>,
    private val paymentProviderHostPort: String,
    private val token: String,
    private val rateLimiter: LeakingBucketRateLimiter,
    private val requestLatency: Summary
) : PaymentExternalSystemAdapter {

    companion object {
        private const val RESPONSE_MARGIN_MS = 100L
        val logger = LoggerFactory.getLogger(PaymentExternalSystemAdapter::class.java)

        val emptyBody = RequestBody.create(null, ByteArray(0))
        val mapper = ObjectMapper().registerKotlinModule()
    }

    private val serviceName = properties.serviceName
    private val accountName = properties.accountName
    private val requestAverageProcessingTime = properties.averageProcessingTime

    @Volatile
    private var providerTimeoutMillis: Long? = null
    private val successfulLatencies = DoubleArray(500)
    private var responseCount = 0
    private var successCount = 0
    private var timeoutCount = 0

    @Synchronized
    private fun updateTimeout(status: String, elapsedMs: Double) {
        responseCount++
        when (status) {
            "200" -> successfulLatencies[successCount++] = elapsedMs
            "408" -> timeoutCount++
        }
        val previous = providerTimeoutMillis
        if (responseCount < successfulLatencies.size && (previous != null || successCount < 100)) return

        // Use the same observation window for P99 and the fraction of timed-out attempts.
        successfulLatencies.sort(0, successCount)
        val p99 = if (successCount == 0) null else successfulLatencies[ceil(successCount * 0.99).toInt() - 1]
        val fraction = timeoutCount.toDouble() / responseCount
        val next = when {
            previous == null -> p99
            fraction > 0.05 -> previous * 1.20
            fraction >= 0.01 -> previous * 1.10
            fraction < 0.001 && p99 != null -> maxOf(previous * 0.95, p99 * 1.05)
            else -> previous.toDouble()
        }
        providerTimeoutMillis = next?.let { ceil(it).toLong().coerceIn(1, Long.MAX_VALUE - RESPONSE_MARGIN_MS) }
        logger.info("[$accountName] P99=$p99 ms, HTTP 408=$timeoutCount/$responseCount, timeout=$providerTimeoutMillis ms")
        responseCount = 0
        successCount = 0
        timeoutCount = 0
    }

    private val client = OkHttpClient.Builder()
        .retryOnConnectionFailure(false)
        .readTimeout(Duration.ZERO)
        .addInterceptor { chain ->
            val timeoutMillis = TimeUnit.NANOSECONDS.toMillis(
                chain.call().timeout().timeoutNanos()
            )

            val providerTimeout = Duration.ofMillis(maxOf(1L, timeoutMillis - RESPONSE_MARGIN_MS))

            val request = chain.request()
            val url = request.url.newBuilder()
                .setQueryParameter("timeout", providerTimeout.toString())
                .build()

            chain.proceed(request.newBuilder().url(url).build())
        }
        .eventListenerFactory {
            object : EventListener() {
                private var started = 0L
                private var statusCode = "unknown"

                override fun callStart(call: Call) {
                    started = System.nanoTime()
                }

                override fun responseHeadersEnd(call: Call, response: Response) {
                    statusCode = response.code.toString()
                }

                private fun observe(status: String) {
                    val elapsedMs = (System.nanoTime() - started) / 1_000_000.0
                    requestLatency.labelValues(serviceName, accountName, status).observe(elapsedMs)
                    if (status != "io_error") updateTimeout(status, elapsedMs)
                }

                override fun callEnd(call: Call) {
                    observe(statusCode)
                }

                override fun callFailed(call: Call, ioe: IOException) {
                    observe("io_error")
                }
            }
        }
        .build()

    override fun performPayment(paymentId: UUID, amount: Int, paymentStartedAt: Long, deadline: Long) {
        val latestStart = deadline - requestAverageProcessingTime.toMillis()
        repeat(3) {
            if (!performPaymentAttempt(paymentId, amount, paymentStartedAt, deadline, latestStart)) return
            if (now() >= latestStart) return
        }
    }

    private fun performPaymentAttempt(
        paymentId: UUID,
        amount: Int,
        paymentStartedAt: Long,
        deadline: Long,
        latestStart: Long
    ): Boolean {
        val transactionId = UUID.randomUUID()
        val request = Request.Builder()
            .url("http://$paymentProviderHostPort/external/process?serviceName=$serviceName&token=$token&accountName=$accountName&transactionId=$transactionId&paymentId=$paymentId&amount=$amount")
            .post(emptyBody)
            .build()

        val submittedAt = now()
        val accepted = submittedAt < latestStart
        paymentESService.update(paymentId) {
            it.logSubmission(accepted, transactionId, submittedAt, Duration.ofMillis(submittedAt - paymentStartedAt))
        }

        fun record(success: Boolean, reason: String?) {
            paymentESService.update(paymentId) {
                it.logProcessing(success, now(), transactionId, reason = reason)
            }
        }

        val result = try {
            rateLimiter.withPermit(latestStart) {
                val call = client.newCall(request)
                val remaining = (deadline - now()).coerceAtLeast(1L)
                val timeout = providerTimeoutMillis?.let { minOf(remaining, it + RESPONSE_MARGIN_MS) } ?: remaining
                call.timeout().timeout(timeout, TimeUnit.MILLISECONDS)
                call.execute().use { it.code to it.body?.string() }
            }
        } catch (e: InterruptedException) {
            try {
                record(false, "Interrupted while waiting for provider")
            } finally {
                Thread.currentThread().interrupt()
            }
            throw e
        } catch (e: IOException) {
            // The provider may already have charged this payment. Never retry an ambiguous outcome.
            logger.error("[$accountName] Payment $paymentId, txId $transactionId failed", e)
            record(false, e.message)
            return false
        }

        if (result == null) {
            record(false, "There is no time for payment")
            throw PaymentRetryException("There is no time for payment")
        }

        val (code, responseBody) = result
        val body = try {
            mapper.readValue(responseBody.orEmpty(), ExternalSysResponse::class.java)
        } catch (e: IOException) {
            logger.warn("[$accountName] Invalid response for payment $paymentId, txId $transactionId, HTTP $code")
            null
        }
        val success = code in 200..299 && body?.result == true
        record(success, body?.message ?: if (body == null) "Invalid response (HTTP $code)" else null)
        logger.debug("[$accountName] Payment $paymentId, txId $transactionId, HTTP $code, success=$success")
        return code == 408 || (code in 200..299 && !success && body?.message == "Temporary error")
    }

    override fun price() = properties.price

    override fun isEnabled() = properties.enabled

    override fun name() = properties.accountName

    override fun accountProperties() = properties

}

public fun now() = System.currentTimeMillis()
