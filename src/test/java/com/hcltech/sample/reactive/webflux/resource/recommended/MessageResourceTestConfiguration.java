package com.hcltech.sample.reactive.webflux.resource.recommended;

import com.hcltech.sample.reactive.webflux.filter.HeaderResolver;
import com.hcltech.sample.reactive.webflux.filter.policy.TenantIdentifierExclusionPolicy;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Import;
import reactor.core.scheduler.Scheduler;
import reactor.core.scheduler.Schedulers;

@TestConfiguration
@Import({TenantIdentifierExclusionPolicy.class, HeaderResolver.class})
class MessageResourceTestConfiguration {

    @Bean(destroyMethod = "dispose")
    Scheduler cpuCoreScheduler() {
        return Schedulers.newParallel("cpu-core-worker", 2);
    }
}
