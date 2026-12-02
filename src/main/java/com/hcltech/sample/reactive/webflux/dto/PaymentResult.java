package com.hcltech.sample.reactive.webflux.dto;

public record PaymentResult(String status, String txnId, String message) {
}
