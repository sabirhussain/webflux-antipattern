package com.hcltech.sample.reactive.webflux.service.recommended;

import com.hcltech.sample.reactive.webflux.annotation.Recommended;
import com.hcltech.sample.reactive.webflux.exception.FraudulentCardException;
import com.hcltech.sample.reactive.webflux.exception.SanctionedCustomerException;
import com.hcltech.sample.reactive.webflux.service.PaymentScreeningService;
import lombok.NonNull;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;

import java.time.Duration;

/**
 * <strong>Caution:</strong> `Mono.delay` is used here to simulate a delay in the service call.
 * In a real-world scenario, this would be replaced with an actual service call to check for fraud or sanctions.
 */
@Service
@Slf4j
@Recommended
public class PaymentScreeningServiceImpl implements PaymentScreeningService {
    public Mono<Boolean> isFraudulent(long cardNumber) {
        return Mono.delay(Duration.ofSeconds(1)).then(Mono.fromCallable(() -> {
            log.info("Checking if card number {} is fraudulent", cardNumber);
            if (cardNumber % 2 == 0) { // Simulate a check for fraud (even card numbers are considered fraudulent)
                throw new FraudulentCardException(cardNumber);
            }

            return false;
        })).subscribeOn(Schedulers.boundedElastic());
    }

    public Mono<Boolean> isSanctioned(@NonNull String customerId) {
        return Mono.delay(Duration.ofSeconds(1)).then(Mono.fromCallable(() -> {
            log.info("Checking if customer {} is sanctioned", customerId);
            if (customerId.startsWith("bot")) { // Simulate a check for sanctions (customer IDs starting with "bot" are considered sanctioned)
                throw new SanctionedCustomerException(customerId);
            }

            return false;
        })).subscribeOn(Schedulers.boundedElastic());
    }
}
