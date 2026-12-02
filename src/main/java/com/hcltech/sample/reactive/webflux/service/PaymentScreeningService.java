package com.hcltech.sample.reactive.webflux.service;

import reactor.core.publisher.Mono;

public interface PaymentScreeningService {

    Mono<Boolean> isFraudulent(long cardNumber);

    Mono<Boolean> isSanctioned(String customerId);
}
