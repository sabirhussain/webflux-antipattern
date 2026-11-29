package com.hcltech.sample.reactive.webflux.service;

import com.hcltech.sample.reactive.webflux.dto.PaymentResult;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import reactor.core.publisher.Mono;

import java.time.Duration;

/**
 * <strong>Caution:</strong> `Mono.delay` is used here to simulate a delay in the service call.
 * In a real-world scenario, this would be replaced with an actual service call to process the payment.
 */
@Service
@Slf4j
public class PaymentService {
    public Mono<PaymentResult> processPayment(long cardNumber, long amount) {
        return Mono.delay(Duration.ofSeconds(1)).then(Mono.fromCallable(() -> {
            log.info("Processing payment for card number {} and amount {}", cardNumber, amount);
            return new PaymentResult("SUCCESS", "TXN123456", "Payment processed successfully");
        }));
    }
}
