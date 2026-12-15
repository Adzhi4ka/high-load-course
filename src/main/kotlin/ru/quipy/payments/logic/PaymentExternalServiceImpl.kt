package ru.quipy.payments.logic

import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.module.kotlin.registerKotlinModule
import io.prometheus.metrics.core.metrics.Summary
import okhttp3.HttpUrl.Companion.toHttpUrl
import okhttp3.Call
import okhttp3.EventListener
import okhttp3.OkHttpClient
import okhttp3.Request
import okhttp3.RequestBody
import okhttp3.Response
import org.slf4j.LoggerFactory
import ru.quipy.common.utils.OngoingWindow
import ru.quipy.common.utils.RateLimiter
import ru.quipy.core.EventSourcingService
import ru.quipy.payments.api.PaymentAggregate
import java.io.IOException
import java.net.SocketTimeoutException
import java.time.Duration
import java.util.*
import java.util.concurrent.TimeUnit


// Advice: always treat time as a Duration
class PaymentExternalSystemAdapterImpl(
    private val properties: PaymentAccountProperties,
    private val paymentESService: EventSourcingService<UUID, PaymentAggregate, PaymentAggregateState>,
    private val paymentProviderHostPort: String,
    private val token: String,
    private val rateLimiter: RateLimiter,
    private val ongoingWindow: OngoingWindow,
    private val requestLatency: Summary
) : PaymentExternalSystemAdapter {

    companion object {
        val logger = LoggerFactory.getLogger(PaymentExternalSystemAdapter::class.java)

        val emptyBody = RequestBody.create(null, ByteArray(0))
        val mapper = ObjectMapper().registerKotlinModule()
    }

    private val serviceName = properties.serviceName
    private val accountName = properties.accountName
    private val requestAverageProcessingTime = properties.averageProcessingTime
    private val rateLimitPerSec = properties.rateLimitPerSec
    private val parallelRequests = properties.parallelRequests

    @Volatile
    private var p95Millis = Long.MAX_VALUE
    private var responseCount = 0

    @Synchronized
    private fun updateP95() {
        if (p95Millis != Long.MAX_VALUE)
            return
        if (++responseCount < 100)
            return

        val point = requestLatency.collect().dataPoints.firstOrNull {
            it.labels["service"] == serviceName &&
            it.labels["account"] == accountName &&
            it.labels["status_code"] == "200"
        } ?: return

        val p95 = point.quantiles.firstOrNull { it.quantile == 0.99 }?.value ?: return
        if (p95.isFinite() && p95 > 0) {
            p95Millis = kotlin.math.ceil(p95).toLong()
            logger.info("[$accountName] p95 timeout: $p95Millis ms")
        }
    }

    private val client = OkHttpClient.Builder()
        .retryOnConnectionFailure(false)
        .readTimeout(Duration.ZERO)
        .addInterceptor { chain ->
            val timeoutMillis = TimeUnit.NANOSECONDS.toMillis(
                chain.call().timeout().timeoutNanos()
            )

            val providerTimeout = Duration.ofMillis(maxOf(1L, timeoutMillis - 100L))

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
                }

                override fun callEnd(call: Call) {
                    observe(statusCode)
                    if (statusCode == "200" && p95Millis == Long.MAX_VALUE) updateP95()
                }

                override fun callFailed(call: Call, ioe: IOException) {
                    observe("io_error")
                }
            }
        }
        .build()

    override fun tryReserve(deadline: Long): Boolean {
        if (!isEnabled() || now() >= deadline - requestAverageProcessingTime.toMillis()) return false
        return ongoingWindow.tryAcquire()
    }

    override fun release() = ongoingWindow.release()

    override fun performPaymentAsync(paymentId: UUID, amount: Int, paymentStartedAt: Long, deadline: Long) {
        val latestStart = deadline - requestAverageProcessingTime.toMillis()
        var attempts = 0

        while (true) {
            val shouldRetry = performPaymentAttempt(
                paymentId, amount, paymentStartedAt, deadline, latestStart
            )

            if (!shouldRetry || ++attempts >= 3) return
        }
    }

    private fun awaitPermit(latestStart: Long): Boolean {
        while (true) {
            val remaining = latestStart - now()
            if (remaining <= 0) return false
            if (rateLimiter.tick()) return true
            try {
                Thread.sleep(minOf(10L, remaining))
            } catch (e: InterruptedException) {
                Thread.currentThread().interrupt()
                throw e
            }
        }
    }

    private fun performPaymentAttempt(
        paymentId: UUID,
        amount: Int,
        paymentStartedAt: Long,
        deadline: Long,
        latestStart: Long
    ): Boolean {
        val permitted = awaitPermit(latestStart)

        logger.warn("[$accountName] Submitting payment request for payment $paymentId")

        val transactionId = UUID.randomUUID()
        return try {
            val request = Request.Builder().run {
                url("http://$paymentProviderHostPort/external/process?serviceName=$serviceName&token=$token&accountName=$accountName&transactionId=$transactionId&paymentId=$paymentId&amount=$amount")
                post(emptyBody)
            }.build()

            if (!permitted || now() >= latestStart) {
                paymentESService.update(paymentId) {
                    it.logSubmission(false, transactionId, now(), Duration.ofMillis(now() - paymentStartedAt))
                }
                paymentESService.update(paymentId) {
                    it.logProcessing(false, now(), transactionId, reason = "There is no time for payment")
                }
                throw PaymentRetryException("There is no time for payment")
            }

            // Вне зависимости от исхода оплаты важно отметить что она была отправлена.
            // Это требуется сделать ВО ВСЕХ СЛУЧАЯХ, поскольку эта информация используется сервисом тестирования.
            paymentESService.update(paymentId) {
                it.logSubmission(success = true, transactionId, now(), Duration.ofMillis(now() - paymentStartedAt))
            }

            logger.info("[$accountName] Submit: $paymentId , txId: $transactionId")

            val remaining = deadline - now()
            if (remaining <= 0) {
                paymentESService.update(paymentId) {
                    it.logProcessing(false, now(), transactionId, reason = "There is no time for payment")
                }
                throw PaymentRetryException("There is no time for payment")
            }
            val call = client.newCall(request)
            val timeout = if (p95Millis == Long.MAX_VALUE) {
                remaining
            } else {
                minOf(remaining, p95Millis + 100L)
            }

            call.timeout().timeout(timeout, TimeUnit.MILLISECONDS)

            call.execute().use { response ->
                val responseBody = response.body?.string()
                val body = try {
                    mapper.readValue(responseBody, ExternalSysResponse::class.java)
                } catch (e: Exception) {
                    logger.error("[$accountName] [ERROR] Payment processed for txId: $transactionId, payment: $paymentId, result code: ${response.code}, reason: $responseBody")
                    ExternalSysResponse(transactionId.toString(), paymentId.toString(), false, e.message)
                }

                logger.warn("[$accountName] Payment processed for txId: $transactionId, payment: $paymentId, succeeded: ${body.result}, message: ${body.message}")

                // Здесь мы обновляем состояние оплаты в зависимости от результата в базе данных оплат.
                // Это требуется сделать ВО ВСЕХ ИСХОДАХ (успешная оплата / неуспешная / ошибочная ситуация)
                paymentESService.update(paymentId) {
                    it.logProcessing(body.result, now(), transactionId, reason = body.message)
                }

                response.code == 408 || (response.isSuccessful && !body.result && body.message == "Temporary error")
            }
        } catch (e: Exception) {
            when (e) {
                is PaymentRetryException -> throw e

                is SocketTimeoutException -> {
                    logger.error("[$accountName] Payment timeout for txId: $transactionId, payment: $paymentId", e)
                    paymentESService.update(paymentId) {
                        it.logProcessing(false, now(), transactionId, reason = "Request timeout.")
                    }
                }

                else -> {
                    logger.error("[$accountName] Payment failed for txId: $transactionId, payment: $paymentId", e)

                    paymentESService.update(paymentId) {
                        it.logProcessing(false, now(), transactionId, reason = e.message)
                    }
                }
            }
            false
        }
    }

    override fun price() = properties.price

    override fun isEnabled() = properties.enabled

    override fun name() = properties.accountName

    override fun maxParallelRequests() = properties.parallelRequests

}

public fun now() = System.currentTimeMillis()
