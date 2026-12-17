package ru.quipy.payments.logic

import org.springframework.stereotype.Service
import java.util.concurrent.CompletableFuture
import java.util.UUID

@Service
class PaymentSystemImpl(
    private val paymentAccounts: List<PaymentExternalSystemAdapter>
) : PaymentService {
    override fun selectAccount(deadline: Long): PaymentExternalSystemAdapter? =
        paymentAccounts.single().takeIf {
            it.isEnabled() && deadline - now() > it.accountProperties().averageProcessingTime.toMillis()
        }

    override fun submitPaymentRequest(paymentId: UUID, amount: Int, paymentStartedAt: Long, deadline: Long, account: PaymentExternalSystemAdapter): CompletableFuture<Unit> {
        return account.performPayment(paymentId, amount, paymentStartedAt, deadline)
    }
}
