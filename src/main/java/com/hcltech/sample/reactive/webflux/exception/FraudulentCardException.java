package com.hcltech.sample.reactive.webflux.exception;

public class FraudulentCardException extends RuntimeException {
    public FraudulentCardException(long cardNumber) {
        super("Fraudulent card detected: " + cardNumber);
    }
}
