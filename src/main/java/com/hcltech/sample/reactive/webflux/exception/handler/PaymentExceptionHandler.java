package com.hcltech.sample.reactive.webflux.exception.handler;

import com.hcltech.sample.reactive.webflux.exception.FraudulentCardException;
import com.hcltech.sample.reactive.webflux.exception.SanctionedCustomerException;
import org.springframework.http.HttpStatus;
import org.springframework.http.ProblemDetail;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;

@RestControllerAdvice
class PaymentExceptionHandler {

    @ExceptionHandler(FraudulentCardException.class)
    ProblemDetail handleFraudulentCardException(FraudulentCardException ex) {
        ProblemDetail problemDetail = ProblemDetail.forStatusAndDetail(HttpStatus.UNPROCESSABLE_CONTENT, ex.getMessage());
        problemDetail.setTitle("Fraudulent Card Detected");
        return problemDetail;
    }

    @ExceptionHandler(SanctionedCustomerException.class)
    ProblemDetail handleSanctionedCustomerException(SanctionedCustomerException ex) {
        ProblemDetail problemDetail = ProblemDetail.forStatusAndDetail(HttpStatus.UNPROCESSABLE_CONTENT, ex.getMessage());
        problemDetail.setTitle("Sanctioned Customer Detected");
        return problemDetail;
    }
}
