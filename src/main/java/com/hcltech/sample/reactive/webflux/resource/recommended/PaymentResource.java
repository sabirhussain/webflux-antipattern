package com.hcltech.sample.reactive.webflux.resource.recommended;

import com.hcltech.sample.reactive.webflux.annotation.Recommended;
import com.hcltech.sample.reactive.webflux.dto.PaymentRequest;
import com.hcltech.sample.reactive.webflux.dto.PaymentResult;
import com.hcltech.sample.reactive.webflux.service.PaymentScreeningService;
import com.hcltech.sample.reactive.webflux.service.PaymentService;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.Parameter;
import lombok.RequiredArgsConstructor;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import reactor.core.publisher.Mono;

@RestController
@RequestMapping("/payments")
@RequiredArgsConstructor
@Recommended
public class PaymentResource {
    private final PaymentScreeningService screeningService;
    private final PaymentService paymentService;

    @Operation(parameters = {@Parameter(ref = "#/components/parameters/TenantHeader")})
    @PutMapping
    public Mono<PaymentResult> processPayment(@RequestBody PaymentRequest paymentRequest) {
        /**
         * process will immediately abort if either of the screening checks fail, and will not wait for the other check to complete.
         * This is a more efficient approach compared to the antipattern implementation which waits for both checks to complete before proceeding.
         */
        return Mono.when(
                        screeningService.isFraudulent(paymentRequest.cardNumber()), //recommended isFraudulent call will throw exception if card is fraudulent.
                        screeningService.isSanctioned(paymentRequest.customerId()) //recommended isSanctioned call will throw exception if customer is sanctioned.
                )
                .then(
                        paymentService.processPayment(paymentRequest.cardNumber(), paymentRequest.amount())
                );
    }
}
