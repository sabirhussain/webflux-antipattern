package com.hcltech.sample.reactive.webflux.resource.antipattern;

import com.hcltech.sample.reactive.webflux.annotation.AntiPattern;
import com.hcltech.sample.reactive.webflux.dto.PaymentRequest;
import com.hcltech.sample.reactive.webflux.dto.PaymentResult;
import com.hcltech.sample.reactive.webflux.service.PaymentScreeningService;
import com.hcltech.sample.reactive.webflux.service.PaymentService;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.Parameter;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;
import reactor.core.publisher.Mono;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

@RestController
@RequestMapping("/payments")
@RequiredArgsConstructor
@AntiPattern //imperative-synchronization
@Slf4j
public class PaymentResource {
    private final PaymentScreeningService screeningService;
    private final PaymentService paymentService;

    @Operation(parameters = {@Parameter(ref = "#/components/parameters/TenantHeader")})
    @PutMapping
    public Mono<PaymentResult> processPayment(@RequestBody PaymentRequest paymentRequest) throws InterruptedException {
        final CountDownLatch latch = new CountDownLatch(2);
        final AtomicReference<Boolean> isScreeningFailed = new AtomicReference<>(false);
        final AtomicReference<Boolean> isAnyScreeningSkipped = new AtomicReference<>(false);

        screeningService.isFraudulent(paymentRequest.cardNumber()).subscribe(
                isFraudulent -> {
                    if (isFraudulent) {
                        log.warn("Payment screening failed for card number: {}. Card is fraudulent.", paymentRequest.cardNumber());
                        isScreeningFailed.set(true);
                    }
                    latch.countDown();
                },
                error -> {
                    log.error("Error occurred while checking if card number {} is fraudulent.", paymentRequest.cardNumber(), error);
                    isAnyScreeningSkipped.set(true);
                    latch.countDown();
                }
        );

        screeningService.isSanctioned(paymentRequest.customerId()).subscribe(
                isSanctioned -> {
                    if (isSanctioned) {
                        log.warn("Payment screening failed for customer ID: {}. Customer is sanctioned.", paymentRequest.customerId());
                        isScreeningFailed.set(true);
                    }
                    latch.countDown();
                },
                error -> {
                    log.error("Error occurred while checking if customer ID {} is sanctioned.", paymentRequest.customerId(), error);
                    isAnyScreeningSkipped.set(true);
                    latch.countDown();
                }
        );

        latch.await(5, TimeUnit.SECONDS);

        if (isScreeningFailed.get() || isAnyScreeningSkipped.get()) {
            return Mono.error(() -> new ResponseStatusException(HttpStatus.UNPROCESSABLE_CONTENT, "Payment request screening failed"));
        }

        return paymentService.processPayment(paymentRequest.cardNumber(), paymentRequest.amount());
    }
}
