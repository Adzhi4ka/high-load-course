package ru.quipy.payments.logic

import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.module.kotlin.registerKotlinModule
import io.prometheus.metrics.core.metrics.Summary
import okhttp3.HttpUrl.Companion.toHttpUrl
import java.net.http.HttpClient
import java.net.http.HttpRequest
import java.net.http.HttpResponse
import java.util.concurrent.CompletableFuture
import java.util.concurrent.Executors
import ru.quipy.common.utils.NamedThreadFactory
import org.slf4j.LoggerFactory
import ru.quipy.common.utils.LeakingBucketRateLimiter
import ru.quipy.core.EventSourcingService
import ru.quipy.payments.api.PaymentAggregate
import java.io.IOException
import java.time.Duration
import java.util.*
import kotlin.math.ceil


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
            previous == null -> p99?.times(1.05)
            fraction > 0.05 -> previous * 1.20
            fraction >= 0.01 -> previous * 1.10
            fraction < 0.001 && p99 != null -> maxOf(previous * 0.95, p99 * 1.05)
            else -> previous.toDouble()
        }
        val floor = requestAverageProcessingTime.toMillis() * 2L
        providerTimeoutMillis = next?.let { ceil(it).toLong().coerceIn(floor, Long.MAX_VALUE - RESPONSE_MARGIN_MS) }
        logger.info("[$accountName] P99=$p99 ms, HTTP 408=$timeoutCount/$responseCount, timeout=$providerTimeoutMillis ms")
        responseCount = 0
        successCount = 0
        timeoutCount = 0
    }

    private val workers = Runtime.getRuntime().availableProcessors().coerceIn(4, 32)
    private val network = Executors.newFixedThreadPool(workers, NamedThreadFactory("provider-io"))
    private val results = Executors.newFixedThreadPool(workers, NamedThreadFactory("payment-results"))
    private val client = HttpClient.newBuilder()
        .executor(network)
        .version(HttpClient.Version.HTTP_1_1)
        .build()
    private val endpoint = "http://$paymentProviderHostPort/external/process".toHttpUrl().newBuilder()
        .addQueryParameter("serviceName", serviceName)
        .addQueryParameter("token", token)
        .addQueryParameter("accountName", accountName)
        .build()

    override fun performPayment(paymentId: UUID, amount: Int, paymentStartedAt: Long, deadline: Long): CompletableFuture<Unit> {
        val latestStart = deadline - requestAverageProcessingTime.toMillis()

        fun attempt(number: Int): CompletableFuture<Unit> {
            val transactionId = UUID.randomUUID()
            val submittedAt = now()
            paymentESService.update(paymentId) {
                it.logSubmission(submittedAt < latestStart, transactionId, submittedAt, Duration.ofMillis(submittedAt - paymentStartedAt))
            }
            fun record(success: Boolean, reason: String?) {
                paymentESService.update(paymentId) {
                    it.logProcessing(success, now(), transactionId, reason = reason)
                }
            }

            var started = 0L
            val pending = try {
                rateLimiter.withPermit(latestStart) {
                    val remaining = (deadline - now()).coerceAtLeast(1L)
                    val timeout = providerTimeoutMillis?.let { minOf(remaining, it + RESPONSE_MARGIN_MS) } ?: remaining
                    val uri = endpoint.newBuilder()
                        .addQueryParameter("paymentId", paymentId.toString())
                        .addQueryParameter("transactionId", transactionId.toString())
                        .addQueryParameter("amount", amount.toString())
                        .addQueryParameter("timeout", Duration.ofMillis((timeout - RESPONSE_MARGIN_MS).coerceAtLeast(1)).toString())
                        .build().toUri()
                    val request = HttpRequest.newBuilder(uri)
                        .timeout(Duration.ofMillis(timeout))
                        .POST(HttpRequest.BodyPublishers.noBody()).build()
                    started = System.nanoTime()
                    client.sendAsync(request, HttpResponse.BodyHandlers.ofString())
                }
            } catch (e: Exception) {
                record(false, e.javaClass.simpleName)
                if (e is InterruptedException) Thread.currentThread().interrupt()
                throw e
            }
            if (pending == null) {
                record(false, "There is no time for payment")
                throw PaymentRetryException("There is no time for payment")
            }

            return pending.whenComplete { response, _ ->
                val elapsed = (System.nanoTime() - started) / 1_000_000.0
                val status = response?.statusCode()?.toString() ?: "io_error"
                requestLatency.labelValues(serviceName, accountName, status).observe(elapsed)
                if (response != null) updateTimeout(status, elapsed)
            }.handleAsync({ response, failure ->
                if (failure != null) {
                    // A transport failure does not establish whether the provider charged the account.
                    record(false, (failure.cause ?: failure).javaClass.simpleName)
                    return@handleAsync false
                }
                val code = response.statusCode()
                val body = try {
                    mapper.readValue(response.body(), ExternalSysResponse::class.java)
                } catch (_: IOException) {
                    null
                }
                val success = code in 200..299 && body?.result == true
                record(success, if (body == null) "Invalid response (HTTP $code)" else body.message)
                code == 408 || (code in 200..299 && !success && body?.message == "Temporary error")
            }, results).thenCompose { retry ->
                if (retry && number < 3 && now() < latestStart) attempt(number + 1)
                else CompletableFuture.completedFuture(Unit)
            }
        }
        return attempt(1)
    }

    override fun price() = properties.price

    override fun isEnabled() = properties.enabled

    override fun name() = properties.accountName

    override fun accountProperties() = properties

}

public fun now() = System.currentTimeMillis()
