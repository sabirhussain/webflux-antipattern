package com.hcltech.sample.reactive.webflux.exception;

public class EntityNotFoundException extends RuntimeException {
    public EntityNotFoundException(long tenantId, String entity) {
        super(entity + " not found for tenant: " + tenantId);
    }
}
