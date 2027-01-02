package com.hcltech.sample.reactive.webflux.config;

import io.swagger.v3.oas.models.Components;
import io.swagger.v3.oas.models.OpenAPI;
import io.swagger.v3.oas.models.media.StringSchema;
import io.swagger.v3.oas.models.parameters.Parameter;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.util.List;

@Configuration
class OpenAPIConfig {

    @Bean
    OpenAPI openAPI() {
        Components components = new Components().addParameters("TenantHeader",
                        new Parameter()
                                .in("header")
                                .name("X-Tenant-ID")
                                .required(true)
                                .description("Tenant ID for multi-tenancy")
                                .example("1"))
                .addParameters("CryptoOperation",
                        new Parameter()
                                .in("query")
                                .name("operation")
                                .required(true)
                                .description("Crypto operation to perform")
                                .schema(new StringSchema()
                                        ._enum(List.of("encrypt", "decrypt"))
                                        ._default("encrypt"))
                                .example("encrypt"));

        return new OpenAPI().components(components);
    }
}
