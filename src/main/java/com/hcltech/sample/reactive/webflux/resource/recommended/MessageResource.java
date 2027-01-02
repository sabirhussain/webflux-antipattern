package com.hcltech.sample.reactive.webflux.resource.recommended;

import com.hcltech.sample.reactive.webflux.annotation.Recommended;
import com.hcltech.sample.reactive.webflux.dto.CryptoRequest;
import com.hcltech.sample.reactive.webflux.service.CryptoService;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.Parameter;
import jakarta.validation.Valid;
import lombok.RequiredArgsConstructor;
import org.springframework.http.MediaType;
import org.springframework.web.bind.annotation.*;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Scheduler;

import java.time.Duration;

@RestController
@RequestMapping("/messages")
@RequiredArgsConstructor
@Recommended
public class MessageResource {

    private final CryptoService cryptoService;
    private final Scheduler cpuCoreScheduler;

    @Operation(parameters = {@Parameter(ref = "#/components/parameters/CryptoOperation")})
    @PostMapping(params = "operation=encrypt", produces = MediaType.TEXT_PLAIN_VALUE)
    public Mono<String> encryptMessage(@RequestBody @Valid Mono<CryptoRequest> request) {
        return request.publishOn(cpuCoreScheduler).map(req ->
                cryptoService.encrypt(req.message(), req.password()));
    }

    @PostMapping(params = "operation=decrypt", produces = MediaType.TEXT_PLAIN_VALUE)
    public Mono<String> decryptMessage(@RequestBody @Valid Mono<CryptoRequest> request) {
        return request.publishOn(cpuCoreScheduler).map(req ->
                cryptoService.decrypt(req.message(), req.password()));
    }

    @GetMapping("/ping")
    public Mono<String> ping() {
        return Mono.delay(Duration.ofMillis(100)).map(ignore -> "pong");
    }
}
