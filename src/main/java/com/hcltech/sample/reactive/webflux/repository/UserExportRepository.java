package com.hcltech.sample.reactive.webflux.repository;

import com.hcltech.sample.reactive.webflux.model.User;
import reactor.core.publisher.Flux;

public interface UserExportRepository {
    Flux<User> findAllByTenantId(long tenantId);
}
