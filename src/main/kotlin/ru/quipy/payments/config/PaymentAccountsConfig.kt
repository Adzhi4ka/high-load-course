package ru.quipy.payments.config

import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule
import com.fasterxml.jackson.module.kotlin.registerKotlinModule
import io.micrometer.prometheusmetrics.PrometheusMeterRegistry
import io.prometheus.metrics.core.metrics.Summary
import org.springframework.beans.factory.annotation.Value
import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Configuration
import ru.quipy.common.utils.OngoingWindow
import ru.quipy.common.utils.SlidingWindowRateLimiter
import ru.quipy.core.EventSourcingService
import ru.quipy.payments.api.PaymentAggregate
import ru.quipy.payments.logic.*
import java.net.URI
import java.net.http.HttpClient
import java.net.http.HttpRequest
import java.net.http.HttpResponse
import java.util.*
import java.time.Duration

import ru.quipy.common.utils.LeakingBucketRateLimiter
import ru.quipy.common.utils.TokenBucketRateLimiter
import java.util.concurrent.TimeUnit


@Configuration
class PaymentAccountsConfig {
    companion object {
        private val javaClient = HttpClient.newBuilder().build()
        private val mapper = ObjectMapper().registerKotlinModule().registerModules(JavaTimeModule())
    }

    @Value("\${payment.hostPort}")
    lateinit var paymentProviderHostPort: String

    @Value("\${payment.service-name}")
    lateinit var serviceName: String

    @Value("\${payment.token}")
    lateinit var token: String

    @Value("#{'\${payment.accounts}'.split(',')}")
    lateinit var allowedAccounts: List<String>

    @Bean
    fun providerRequestLatency(registry: PrometheusMeterRegistry): Summary =
        Summary.builder()
            .name("payment_provider_request_latency_milliseconds")
            .help("Provider HTTP call latency in milliseconds, including the response body.")
            .quantile(0.5, 0.01)
            .quantile(0.8, 0.005)
            .quantile(0.95, 0.005)
            .quantile(0.99, 0.005)
            .labelNames("service", "account", "status_code")
            .register(registry.prometheusRegistry)

    @Bean
    fun accountAdapters(
        paymentService: EventSourcingService<UUID, PaymentAggregate, PaymentAggregateState>,
        providerRequestLatency: Summary
    ): List<PaymentExternalSystemAdapter> {
        val request = HttpRequest.newBuilder()
            .uri(URI("http://${paymentProviderHostPort}/external/accounts?serviceName=$serviceName&token=$token"))
            .GET()
            .build()

        val resp = javaClient.send(request, HttpResponse.BodyHandlers.ofString())

        println("\nPayment accounts list:")
        return mapper.readValue<List<PaymentAccountProperties>>(
            resp.body(),
            mapper.typeFactory.constructCollectionType(List::class.java, PaymentAccountProperties::class.java)
        )
            .filter { it.accountName in allowedAccounts }
            .map { it.copy(enabled = true) }
            .onEach(::println)
            .map {
                PaymentExternalSystemAdapterImpl(
                    it,
                    paymentService,
                    paymentProviderHostPort,
                    token,
                    LeakingBucketRateLimiter(
                        rate = 1L,
                        window = Duration.ofMillis((1000L + it.rateLimitPerSec - 1) / it.rateLimitPerSec),
                        bucketSize = 1
                    ),
                    // TokenBucketRateLimiter(
                    //     rate = 1,
                    //     bucketMaxCapacity = 1,
                    //     window = (1000L + it.rateLimitPerSec - 1) / it.rateLimitPerSec,
                    //     timeUnit = TimeUnit.MILLISECONDS
                    // ),
                    OngoingWindow(it.parallelRequests),
                    providerRequestLatency
                )
            }
    }
}
