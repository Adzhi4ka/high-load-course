package ru.quipy.payments.logic

import io.micrometer.core.instrument.MeterRegistry
import io.micrometer.core.instrument.Tags
import io.micrometer.core.instrument.binder.jvm.ExecutorServiceMetrics
import org.slf4j.Logger
import org.slf4j.LoggerFactory
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.stereotype.Service
import org.springframework.http.HttpHeaders
import org.springframework.http.HttpStatus
import org.springframework.web.server.ResponseStatusException
import ru.quipy.common.utils.NamedThreadFactory
import ru.quipy.core.EventSourcingService
import ru.quipy.payments.api.PaymentAggregate
import java.util.*
import java.util.concurrent.CompletableFuture
import java.util.concurrent.ThreadPoolExecutor
import java.util.concurrent.TimeUnit
import java.util.concurrent.RejectedExecutionException
import java.util.concurrent.LinkedBlockingQueue
import kotlin.math.ceil

@Service
class OrderPayer(
    paymentAccounts: List<PaymentExternalSystemAdapter>,
    registry: MeterRegistry
) {

    companion object {
        val logger: Logger = LoggerFactory.getLogger(OrderPayer::class.java)
    }

    @Autowired
    private lateinit var paymentESService: EventSourcingService<UUID, PaymentAggregate, PaymentAggregateState>

    @Autowired
    private lateinit var paymentService: PaymentService

    private val provider = paymentAccounts.single().accountProperties()
    private val averageMillis = provider.averageProcessingTime.toMillis().coerceAtLeast(1L)
    private val estimatedRps = minOf(provider.rateLimitPerSec.toDouble(), provider.parallelRequests * 1000.0 / averageMillis)
    private val paymentThreads = ceil(2 * estimatedRps * averageMillis / 1000).toInt()
        .coerceIn(1, minOf(provider.parallelRequests, 128))
    private val queueCapacity = ceil(estimatedRps * 6).toInt().coerceIn(1, 512)

    private val paymentExecutor = ThreadPoolExecutor(
        paymentThreads,
        paymentThreads,
        0L,
        TimeUnit.MILLISECONDS,
        LinkedBlockingQueue<Runnable>(queueCapacity),
        NamedThreadFactory("payment-submission-executor"),
        ThreadPoolExecutor.AbortPolicy()
    )

    init {
        val tags = Tags.of("service", provider.serviceName)
        ExecutorServiceMetrics(paymentExecutor, "payment-submission-executor", tags).bindTo(registry)
        logger.info("Payment account {}: threads={}, queueCapacity={}", provider.accountName, paymentThreads, queueCapacity)
    }

    fun processPayment(orderId: UUID, amount: Int, paymentId: UUID, deadline: Long): CompletableFuture<Long> {
        val createdAt = System.currentTimeMillis()
        if (deadline - createdAt <= averageMillis) throw PaymentRetryException("There is no time for payment")

        return try {
            CompletableFuture.supplyAsync({
                val account = paymentService.tryReserveAccount(deadline)
                    ?: throw PaymentRetryException("No payment account resource available")
                try {
                    val createdEvent = paymentESService.create {
                        it.create(
                            paymentId,
                            orderId,
                            amount
                        )
                    }
                    logger.trace("Payment ${createdEvent.paymentId} for order $orderId created.")

                    paymentService.submitPaymentRequest(paymentId, amount, createdAt, deadline, account)
                    createdAt
                } finally {
                    account.release()
                }
            }, paymentExecutor)
        } catch (e: RejectedExecutionException) {
            throw PaymentRetryException("Payment executor is busy")
        }
    }
}

internal class PaymentRetryException(reason: String) :
    ResponseStatusException(HttpStatus.TOO_MANY_REQUESTS, reason) {
    override fun getHeaders(): HttpHeaders = HttpHeaders().apply {
        set(HttpHeaders.RETRY_AFTER, (System.currentTimeMillis() + 100L).toString())
    }
}
