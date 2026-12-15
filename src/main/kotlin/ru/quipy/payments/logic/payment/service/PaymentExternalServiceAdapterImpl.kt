package ru.quipy.payments.logic.payment.service

import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.module.kotlin.registerKotlinModule
import io.micrometer.core.instrument.Counter
import io.micrometer.core.instrument.MeterRegistry
import io.micrometer.core.instrument.Tag
import io.micrometer.core.instrument.Timer
import okhttp3.Call
import okhttp3.Callback
import okhttp3.ConnectionPool
import okhttp3.Dispatcher
import okhttp3.HttpUrl
import okhttp3.HttpUrl.Companion.toHttpUrl
import okhttp3.OkHttpClient
import okhttp3.Protocol
import okhttp3.Request
import okhttp3.RequestBody.Companion.toRequestBody
import okhttp3.Response
import org.slf4j.LoggerFactory
import ru.quipy.common.utils.NamedThreadFactory
import ru.quipy.common.utils.ratelimiter.implementation.SlidingWindowRateLimiter
import ru.quipy.common.utils.window.OngoingWindow
import ru.quipy.core.EventSourcingService
import ru.quipy.payments.api.PaymentAggregate
import ru.quipy.payments.logic.PaymentAggregateState
import ru.quipy.payments.logic.entities.ExternalSysResponse
import ru.quipy.payments.logic.payment.entities.PaymentAccountProperties
import java.io.IOException
import java.io.InterruptedIOException
import java.net.HttpURLConnection.HTTP_CLIENT_TIMEOUT
import java.time.Duration
import java.util.*
import java.util.concurrent.CompletableFuture
import java.util.concurrent.Executors
import java.util.concurrent.RejectedExecutionException
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicInteger

class PaymentExternalServiceAdapterImpl(
    private val properties: PaymentAccountProperties,
    private val paymentESService: EventSourcingService<UUID, PaymentAggregate, PaymentAggregateState>,
    private val paymentProviderHostPort: String,
    private val token: String,
    private val meterRegistry: MeterRegistry,
) : PaymentExternalServiceAdapter {
    companion object {
        val logger = LoggerFactory.getLogger(PaymentExternalServiceAdapter::class.java)
        val mapper = ObjectMapper().registerKotlinModule()
        private val emptyBody = ByteArray(0).toRequestBody()
        private val retryScheduler = Executors.newScheduledThreadPool(8, NamedThreadFactory("payment-delayed-retry"))

        fun now() = System.currentTimeMillis()

        private const val RATE_LIMIT_BACKOFF_BASE_MS = 200L
        private const val RATE_LIMIT_BACKOFF_MAX_MS = 2000L
        private const val RETRY_BACKOFF_MS = 50L
        private const val MAX_TEMPORARY_ERROR_RETRIES = 1
        private const val PROVIDER_TIMEOUT_FACTOR = 2.8
    }

    private val serviceName = properties.serviceName
    private val accountName = properties.accountName
    private val requestAverageProcessingTime = properties.averageProcessingTime
    private val maxCallMillis = (requestAverageProcessingTime.toMillis() * PROVIDER_TIMEOUT_FACTOR)
        .toLong().coerceIn(1L, Int.MAX_VALUE.toLong())
    private val rateLimitPerSec = properties.rateLimitPerSec
    private val parallelRequests = properties.parallelRequests

    private val rateLimiter = SlidingWindowRateLimiter(
        rate = rateLimitPerSec.toLong(),
        window = Duration.ofSeconds(1),
    )

    private val parallelWindow = OngoingWindow(parallelRequests)

    private val providerDispatcher = Dispatcher().apply {
        maxRequests = maxOf(64, parallelRequests)
        maxRequestsPerHost = maxRequests
    }
    private val httpClient = OkHttpClient.Builder()
        .dispatcher(providerDispatcher)
        .protocols(listOf(Protocol.H2_PRIOR_KNOWLEDGE))
        .connectTimeout(Duration.ofSeconds(5))
        .callTimeout(maxCallMillis, TimeUnit.MILLISECONDS)
        .readTimeout(Duration.ZERO)
        .writeTimeout(Duration.ofSeconds(10))
        .retryOnConnectionFailure(false)
        .connectionPool(ConnectionPool(500, 5, TimeUnit.MINUTES))
        .build()

    private val waitingForSlot = AtomicInteger()
    private val waitingForRatePermit = AtomicInteger()

    private val accountTag = Tag.of("account", accountName)

    private val incomingPaymentsCounter: Counter = Counter.builder("payment_incoming_total")
        .tag("account", accountName)
        .tag("service", serviceName)
        .description("Total number of incoming payment requests")
        .register(meterRegistry)

    private val outgoingRequestsCounter: Counter = Counter.builder("payment_outgoing_total")
        .tag("account", accountName)
        .tag("service", serviceName)
        .description("Total number of outgoing HTTP requests to the payment provider")
        .register(meterRegistry)

    private val succeededPaymentsCounter: Counter = Counter.builder("payment_succeeded_total")
        .tag("account", accountName)
        .tag("service", serviceName)
        .description("Total number of successfully processed payments")
        .register(meterRegistry)



    private val parallelWaitCounter: Counter = Counter.builder("payment_parallel_wait_total")
        .tag("account", accountName)
        .tag("service", serviceName)
        .description("Total number of attempts to acquire a parallel window slot")
        .register(meterRegistry)

    private val parallelTimeoutCounter: Counter = Counter.builder("payment_parallel_timeout_total")
        .tag("account", accountName)
        .tag("service", serviceName)
        .description("Total number of failed attempts to acquire a parallel window slot")
        .register(meterRegistry)

    private val rateWaitCounter: Counter = Counter.builder("payment_rate_wait_total")
        .tag("account", accountName)
        .tag("service", serviceName)
        .description("Total number of attempts to acquire a rate limiter permit")
        .register(meterRegistry)

    private val rateTimeoutCounter: Counter = Counter.builder("payment_rate_timeout_total")
        .tag("account", accountName)
        .tag("service", serviceName)
        .description("Total number of failed attempts to acquire a rate limiter permit")
        .register(meterRegistry)

    private val temporaryErrorRetryCounter: Counter = Counter.builder("payment_temporary_retry_total")
        .tag("account", accountName)
        .tag("service", serviceName)
        .description("Total number of retries requested after a temporary provider error")
        .register(meterRegistry)

    private val timeoutRetryCounter = Counter.builder("payment_timeout_retry_total")
        .tag("account", accountName)
        .tag("service", serviceName)
        .description("Provider calls retried after HTTP 408 or a client timeout")
        .register(meterRegistry)

    private val providerCallDuration = Timer.builder("payment_provider_call_duration")
        .tag("account", accountName)
        .tag("service", serviceName)
        .description("Time spent on one HTTP call to the payment provider")
        .publishPercentiles(0.5, 0.9, 0.95, 0.99)
        .register(meterRegistry)

    init {
        meterRegistry.gauge("payment_http_in_flight", listOf(accountTag), providerDispatcher) {
            it.runningCallsCount().toDouble()
        }
        meterRegistry.gauge("payment_http_queued", listOf(accountTag), providerDispatcher) {
            it.queuedCallsCount().toDouble()
        }

        meterRegistry.gauge("payment_parallel_window_queue_size", listOf(accountTag), waitingForSlot)
        meterRegistry.gauge("payment_rate_wait_queued", listOf(accountTag), waitingForRatePermit)

        meterRegistry.gauge(
            "payment_parallel_window_available_slots",
            listOf(accountTag),
            parallelWindow,
        ) { it.availableSlots().toDouble() }

        meterRegistry.gauge(
            "payment_rate_limiter_current_count",
            listOf(accountTag),
            rateLimiter,
        ) { it.currentCount().toDouble() }
    }

    override fun name() = properties.accountName
    override fun isEnabled() = properties.enabled
    override fun price() = properties.price

    override fun requestPaymentAsync(
        paymentId: UUID,
        amount: Int,
        paymentStartedAt: Long,
        deadline: Long,
        attemptNumber: Int,
    ): CompletableFuture<Boolean> {
        incomingPaymentsCounter.increment()
        val transactionId = UUID.randomUUID()
        val paymentUrl = "http://$paymentProviderHostPort/external/process".toHttpUrl().newBuilder()
            .addQueryParameter("serviceName", serviceName)
            .addQueryParameter("token", token)
            .addQueryParameter("accountName", accountName)
            .addQueryParameter("transactionId", transactionId.toString())
            .addQueryParameter("paymentId", paymentId.toString())
            .addQueryParameter("amount", amount.toString())
            .build()

        paymentESService.update(paymentId) {
            val submittedAt = now()
            it.logSubmission(true, transactionId, submittedAt, Duration.ofMillis(submittedAt - paymentStartedAt))
        }

        return ProviderPayment(paymentId, transactionId, paymentUrl, deadline, attemptNumber).apply {
            dispatch()
        }.completion
    }

    private inner class ProviderPayment(
        private val paymentId: UUID,
        private val transactionId: UUID,
        private val paymentUrl: HttpUrl,
        private val deadline: Long,
        private val attemptNumber: Int,
    ) {
        // False asks OrderPayer to start a new transaction for this account.
        val completion = CompletableFuture<Boolean>()
        private var lastFailureReason: String? = null
        private var providerLimitResponses = 0

        fun dispatch() {
            if (deadline <= now()) {
                persistResult(false, lastFailureReason ?: "Deadline exceeded")
                return
            }

            parallelWaitCounter.increment()
            if (!parallelWindow.tryAcquire(Duration.ZERO)) {
                retryLater(RETRY_BACKOFF_MS, queued = waitingForSlot, expired = parallelTimeoutCounter)
                return
            }

            rateWaitCounter.increment()
            if (!rateLimiter.tick()) {
                parallelWindow.release()
                retryLater(RETRY_BACKOFF_MS, queued = waitingForRatePermit, expired = rateTimeoutCounter)
                return
            }

            val remainingMillis = deadline - now()
            if (remainingMillis <= 0) {
                parallelWindow.release()
                persistResult(false, lastFailureReason ?: "Deadline exceeded")
                return
            }

            val timeoutMillis = minOf(maxCallMillis, remainingMillis)
            val requestUrl = paymentUrl.newBuilder()
                .addQueryParameter("timeout", Duration.ofMillis(timeoutMillis).toString())
                .build()
            val request = Request.Builder().url(requestUrl).post(emptyBody).build()

            val sample = Timer.start(meterRegistry)
            outgoingRequestsCounter.increment()
            try {
                val call = httpClient.newCall(request)
                call.timeout().timeout(timeoutMillis, TimeUnit.MILLISECONDS)
                call.enqueue(object : Callback {
                    override fun onFailure(call: Call, e: IOException) {
                        releaseRequest(sample)
                        onTransportFailure(e)
                    }

                    override fun onResponse(call: Call, response: Response) {
                        val payload = try {
                            response.use { if (it.code == HTTP_CLIENT_TIMEOUT) null else it.body?.string() }
                        } catch (e: IOException) {
                            onTransportFailure(e)
                            return
                        } catch (e: Exception) {
                            completion.completeExceptionally(e)
                            return
                        } finally {
                            releaseRequest(sample)
                        }
                        onProviderResponse(response.code, payload)
                    }
                })
            } catch (e: Exception) {
                releaseRequest(sample)
                onTransportFailure(e)
            }
        }

        private fun releaseRequest(sample: Timer.Sample) {
            parallelWindow.release()
            sample.stop(providerCallDuration)
        }

        private fun onTransportFailure(failure: Throwable) {
            val timedOut = failure is InterruptedIOException
            if (timedOut) timeoutRetryCounter.increment()
            val reason = if (timedOut) "Request timeout" else failure.message ?: "Provider request failed"
            logger.debug("[{}] Payment request {} failed", accountName, paymentId, failure)
            retryLater(RETRY_BACKOFF_MS, reason)
        }

        private fun onProviderResponse(status: Int, body: String?) {
            if (status == HTTP_CLIENT_TIMEOUT) {
                timeoutRetryCounter.increment()
                retryLater(RETRY_BACKOFF_MS, "Provider timeout (HTTP 408)")
                return
            }

            val response = try {
                mapper.readValue(body, ExternalSysResponse::class.java)
            } catch (e: Exception) {
                logger.debug("[{}] Could not parse provider response for {} (HTTP {})", accountName, paymentId, status, e)
                retryLater(RETRY_BACKOFF_MS, "Invalid payment response (HTTP $status)")
                return
            }

            if (response.result) {
                persistResult(true, response.message)
                return
            }

            val reason = response.message
            val rateLimited = reason?.contains("Rate limit", ignoreCase = true) == true
            val parallelLimited = reason?.contains("Parallel requests limit", ignoreCase = true) == true
            if (rateLimited || parallelLimited) {
                val backoffMillis = minOf(
                    RATE_LIMIT_BACKOFF_BASE_MS * (1L shl providerLimitResponses.coerceAtMost(3)),
                    RATE_LIMIT_BACKOFF_MAX_MS,
                )
                providerLimitResponses++
                retryLater(backoffMillis, reason)
            } else if (reason?.contains("Temporary error", ignoreCase = true) == true &&
                attemptNumber < MAX_TEMPORARY_ERROR_RETRIES
            ) {
                temporaryErrorRetryCounter.increment()
                completion.complete(false)
            } else {
                persistResult(false, reason)
            }
        }

        private fun retryLater(
            delayMillis: Long,
            reason: String? = null,
            queued: AtomicInteger? = null,
            expired: Counter? = null,
        ) {
            if (reason != null) lastFailureReason = reason
            val remainingMillis = deadline - now()
            if (remainingMillis <= 0) {
                expired?.increment()
                persistResult(false, lastFailureReason ?: "Deadline exceeded")
                return
            }
            queued?.incrementAndGet()
            try {
                retryScheduler.schedule({
                    queued?.decrementAndGet()
                    if (deadline <= now()) expired?.increment()
                    try {
                        dispatch()
                    } catch (e: Exception) {
                        completion.completeExceptionally(e)
                    }
                }, minOf(remainingMillis, delayMillis), TimeUnit.MILLISECONDS)
            } catch (e: RejectedExecutionException) {
                queued?.decrementAndGet()
                completion.completeExceptionally(e)
            }
        }

        private fun persistResult(success: Boolean, reason: String?) {
            try {
                paymentESService.update(paymentId) {
                    it.logProcessing(success, now(), transactionId, reason)
                }
                if (success) succeededPaymentsCounter.increment()
                completion.complete(true)
            } catch (e: Exception) {
                completion.completeExceptionally(e)
            }
        }
    }

    override fun throughputPerMs(): Double {
        val accountThroughputRps = minOf(
            rateLimitPerSec.toDouble(),
            parallelRequests.toDouble() / requestAverageProcessingTime.toMillis() * 1000.0
        )
        return accountThroughputRps / 1000.0
    }
    override fun averageProcessingTimeMs(): Long = requestAverageProcessingTime.toMillis()
}
