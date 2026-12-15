package ru.quipy.payments.logic.payment.service

import org.slf4j.LoggerFactory
import org.springframework.stereotype.Service
import java.util.*
import java.util.concurrent.CompletableFuture

@Service
class PaymentServiceImpl(
    private val paymentAccounts: List<PaymentExternalServiceAdapter>
) : PaymentService {
    companion object {
        val logger = LoggerFactory.getLogger(PaymentServiceImpl::class.java)
    }

    override fun submitPaymentsAsync(
        paymentId: UUID,
        amount: Int,
        paymentStartedAt: Long,
        deadline: Long,
        attemptNumber: Int,
        accountsToRetry: Set<String>?,
    ): CompletableFuture<Set<String>> {
        val accounts = paymentAccounts.filter { accountsToRetry == null || it.name() in accountsToRetry }
        return accounts.fold(CompletableFuture.completedFuture(emptySet<String>())) { previous, account ->
            previous.thenCompose { retryAccounts ->
                account.requestPaymentAsync(paymentId, amount, paymentStartedAt, deadline, attemptNumber)
                    .thenApply { completed -> if (completed) retryAccounts else retryAccounts + account.name() }
            }
        }
    }

    override fun totalThroughputPerMs(): Double {
        return paymentAccounts
            .filter { it.isEnabled() }
            .sumOf { it.throughputPerMs() }
    }

    override fun averageProcessingTimeMs(): Long {
        val accounts = paymentAccounts.filter { it.isEnabled() }
        if (accounts.isEmpty()) return 1000L
        return accounts.maxOf { it.averageProcessingTimeMs() }
    }
}
