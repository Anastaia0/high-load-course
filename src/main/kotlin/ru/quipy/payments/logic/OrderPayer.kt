package ru.quipy.payments.logic

import jakarta.annotation.PostConstruct
import org.slf4j.Logger
import org.slf4j.LoggerFactory
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.stereotype.Service
import ru.quipy.common.utils.CallerBlockingRejectedExecutionHandler
import ru.quipy.common.utils.NamedThreadFactory
import ru.quipy.common.utils.ratelimiter.RateLimiter
import ru.quipy.common.utils.ratelimiter.implementation.LeakingBucketRateLimiter
import ru.quipy.core.EventSourcingService
import ru.quipy.payments.api.PaymentAggregate
import ru.quipy.payments.logic.payment.service.PaymentService
import java.time.Duration
import java.util.*
import java.util.concurrent.SynchronousQueue
import java.util.concurrent.ThreadLocalRandom
import java.util.concurrent.ThreadPoolExecutor
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicInteger

@Service
class OrderPayer {
    companion object {
        val logger: Logger = LoggerFactory.getLogger(OrderPayer::class.java)

        private const val MIN_RETRY_AFTER_MS = 200L
        private const val MAX_RETRY_AFTER_MS = 1000L
        private const val PAYMENT_CORE_EXECUTOR_THREADS = 256
        private const val PAYMENT_MAX_EXECUTOR_THREADS = 2048
        private const val PAYMENT_EXECUTOR_KEEP_ALIVE_SECONDS = 60L

        private const val INGRESS_FALLBACK_RATE_PER_SEC = 11L
        private const val INGRESS_BUCKET_SECONDS = 60
    }

    @Autowired
    private lateinit var paymentESService: EventSourcingService<UUID, PaymentAggregate, PaymentAggregateState>

    @Autowired
    private lateinit var paymentService: PaymentService

    private val paymentDispatchExecutor = ThreadPoolExecutor(
        PAYMENT_CORE_EXECUTOR_THREADS,
        PAYMENT_MAX_EXECUTOR_THREADS,
        PAYMENT_EXECUTOR_KEEP_ALIVE_SECONDS,
        TimeUnit.SECONDS,
        SynchronousQueue(),
        NamedThreadFactory("payment-dispatch"),
        CallerBlockingRejectedExecutionHandler()
    )

    private val paymentsInFlight = AtomicInteger(0)

    private lateinit var incomingPaymentLimiter: RateLimiter

    @PostConstruct
    fun initIngressLimiter() {
        val throughputPerSec = paymentService.totalThroughputPerMs() * 1000.0
        val rate = if (throughputPerSec > 0.0) {
            throughputPerSec.toLong().coerceAtLeast(1L)
        } else {
            INGRESS_FALLBACK_RATE_PER_SEC
        }
        incomingPaymentLimiter = LeakingBucketRateLimiter(
            rate = rate,
            window = Duration.ofSeconds(1),
            bucketSize = (rate * INGRESS_BUCKET_SECONDS).coerceAtMost(Int.MAX_VALUE.toLong()).toInt(),
        )
    }

    fun tryReserveSlot(deadline: Long): Boolean {
        val remainingMs = deadline - System.currentTimeMillis()
        if (remainingMs <= 0) return false
        val throughputPerMs = paymentService.totalThroughputPerMs()
        if (throughputPerMs <= 0.0) return false
        val averageProcessingMillis = paymentService.averageProcessingTimeMs()
        if (averageProcessingMillis <= 0) return false

        val capacity = queueCapacity(throughputPerMs, averageProcessingMillis, remainingMs)
        if (capacity <= 0) return false

        synchronized(paymentsInFlight) {
            if (paymentsInFlight.get() >= capacity) return false
            if (!incomingPaymentLimiter.tick()) return false
            paymentsInFlight.incrementAndGet()
            return true
        }
    }

    private fun queueCapacity(throughputPerMs: Double, averageProcessingMillis: Long, remainingMs: Long): Long {
        val waitBudgetMs = (remainingMs - averageProcessingMillis).coerceAtLeast(0L)
        return (throughputPerMs * waitBudgetMs).toLong()
    }

    fun retryAfterMs(deadline: Long): Long {
        val remainingMs = deadline - System.currentTimeMillis()
        if (remainingMs <= 0) return MIN_RETRY_AFTER_MS
        val throughputPerMs = paymentService.totalThroughputPerMs()
        if (throughputPerMs <= 0.0) return MIN_RETRY_AFTER_MS
        val averageProcessingMillis = paymentService.averageProcessingTimeMs()
        if (averageProcessingMillis <= 0) return MIN_RETRY_AFTER_MS

        val capacity = queueCapacity(throughputPerMs, averageProcessingMillis, remainingMs)
        val excess = (paymentsInFlight.get() - capacity).coerceAtLeast(1L)
        val waitMs = (excess / throughputPerMs).toLong()

        val maxAllowed = (remainingMs - 200L).coerceAtLeast(MIN_RETRY_AFTER_MS)
        return waitMs.coerceIn(MIN_RETRY_AFTER_MS, minOf(MAX_RETRY_AFTER_MS, maxAllowed)) + ThreadLocalRandom.current().nextLong(0L, 100L)
    }

    fun processPayment(orderId: UUID, amount: Int, paymentId: UUID, deadline: Long): Long {
        val createdAt = System.currentTimeMillis()
        try {
            paymentDispatchExecutor.submit {
                runPaymentAttempt(paymentId, orderId, amount, createdAt, deadline)
            }
        } catch (e: Exception) {
            paymentsInFlight.decrementAndGet()
            throw e
        }
        return createdAt
    }

    private fun runPaymentAttempt(
        paymentId: UUID,
        orderId: UUID,
        amount: Int,
        createdAt: Long,
        deadline: Long,
        attemptNumber: Int = 0,
        accountsToRetry: Set<String>? = null,
    ) {
        var awaitingResult = false
        try {
            if (attemptNumber == 0) {
                paymentESService.create { it.create(paymentId, orderId, amount) }
            }

            if (System.currentTimeMillis() >= deadline) {
                paymentESService.update(paymentId) {
                    it.logProcessing(false, System.currentTimeMillis(), reason = "Deadline exceeded")
                }
                return
            }

            paymentService.submitPaymentsAsync(
                paymentId, amount, createdAt, deadline, attemptNumber, accountsToRetry,
            ).whenComplete { retryAccounts, failure ->
                var retryQueued = false
                try {
                    if (failure != null) {
                        recordPaymentFailure(paymentId, attemptNumber, failure)
                    } else if (retryAccounts.isNotEmpty()) {
                        paymentDispatchExecutor.submit {
                            runPaymentAttempt(paymentId, orderId, amount, createdAt, deadline, attemptNumber + 1, retryAccounts)
                        }
                        retryQueued = true
                    }
                } catch (e: Exception) {
                    recordPaymentFailure(paymentId, attemptNumber, e)
                } finally {
                    if (!retryQueued) paymentsInFlight.decrementAndGet()
                }
            }
            awaitingResult = true
        } catch (e: Exception) {
            recordPaymentFailure(paymentId, attemptNumber, e)
        } finally {
            if (!awaitingResult) paymentsInFlight.decrementAndGet()
        }
    }

    private fun recordPaymentFailure(paymentId: UUID, attemptNumber: Int, failure: Throwable) {
        logger.error("Payment {} attempt {} failed", paymentId, attemptNumber + 1, failure)
        runCatching {
            paymentESService.update(paymentId) {
                it.logProcessing(false, System.currentTimeMillis(), reason = failure.message ?: "Payment attempt failed")
            }
        }.onFailure {
            logger.error("Failed to record payment failure for {}", paymentId, it)
        }
    }
}
