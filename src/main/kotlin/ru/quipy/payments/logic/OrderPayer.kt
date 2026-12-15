package ru.quipy.payments.logic

import org.slf4j.Logger
import org.slf4j.LoggerFactory
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.stereotype.Service
import org.springframework.http.HttpHeaders
import org.springframework.http.HttpStatus
import org.springframework.web.server.ResponseStatusException
import ru.quipy.common.utils.CallerBlockingRejectedExecutionHandler
import ru.quipy.common.utils.NamedThreadFactory
import ru.quipy.core.EventSourcingService
import ru.quipy.payments.api.PaymentAggregate
import java.util.*
import java.util.concurrent.CompletableFuture
import java.util.concurrent.ThreadPoolExecutor
import java.util.concurrent.TimeUnit
import java.util.concurrent.RejectedExecutionException
import java.util.concurrent.SynchronousQueue

@Service
class OrderPayer(
    private val paymentAccounts: List<PaymentExternalSystemAdapter>
) {

    companion object {
        val logger: Logger = LoggerFactory.getLogger(OrderPayer::class.java)
    }

    @Autowired
    private lateinit var paymentESService: EventSourcingService<UUID, PaymentAggregate, PaymentAggregateState>

    @Autowired
    private lateinit var paymentService: PaymentService

    private val paymentThreads = paymentAccounts.filter { it.isEnabled() }
                                                .sumOf { it.maxParallelRequests() }

    private val paymentExecutor = ThreadPoolExecutor(
        paymentThreads,
        paymentThreads,
        0L,
        TimeUnit.MILLISECONDS,
        SynchronousQueue<Runnable>(),
        NamedThreadFactory("payment-submission-executor"),
        ThreadPoolExecutor.AbortPolicy()
    )

    fun processPayment(orderId: UUID, amount: Int, paymentId: UUID, deadline: Long): CompletableFuture<Long> {
        val createdAt = System.currentTimeMillis()
        val account = paymentService.tryReserveAccount(deadline)
            ?: throw PaymentRetryException("No payment account resource available")

        return try {
            CompletableFuture.supplyAsync({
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
            account.release()
            throw PaymentRetryException("Payment executor is busy")
        } catch (e: Exception) {
            account.release()
            throw e
        }
    }
}

internal class PaymentRetryException(reason: String) :
    ResponseStatusException(HttpStatus.TOO_MANY_REQUESTS, reason) {
    override fun getHeaders(): HttpHeaders = HttpHeaders().apply {
        set(HttpHeaders.RETRY_AFTER, (System.currentTimeMillis() + 100L).toString())
    }
}
