package com.hcltech.sample.reactive.webflux.dto;

public record PaymentRequest(long cardNumber, long amount, String customerId, String requestId) {
}
