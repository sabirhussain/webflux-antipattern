package com.hcltech.sample.reactive.webflux.exception;

public class SanctionedCustomerException extends RuntimeException {
    public SanctionedCustomerException(String customerId) {
        super("Sanctioned customer detected: " + customerId);
    }
}
