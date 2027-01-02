package com.hcltech.sample.reactive.webflux.dto;

import jakarta.validation.constraints.NotBlank;

public record CryptoRequest(@NotBlank String message, @NotBlank String password) {
}
