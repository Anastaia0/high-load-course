package ru.quipy.payments.logic.payment.service

import java.util.*
import java.util.concurrent.CompletableFuture

interface PaymentService {
    /**
     * Submit payment request to some external service.
     */
    fun submitPaymentsAsync(
        paymentId: UUID,
        amount: Int,
        paymentStartedAt: Long,
        deadline: Long,
        attemptNumber: Int = 0,
        accountsToRetry: Set<String>? = null,
    ): CompletableFuture<Set<String>>

    fun totalThroughputPerMs(): Double
    fun averageProcessingTimeMs(): Long
}
