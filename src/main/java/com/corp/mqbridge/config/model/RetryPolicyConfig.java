package com.corp.mqbridge.config.model;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonProperty;

@JsonIgnoreProperties(ignoreUnknown = true)
public record RetryPolicyConfig(
        @JsonProperty("maxAttempts") int maxAttempts,
        @JsonProperty("backoff") BackoffConfig backoff
) {
    public RetryPolicyConfig {
        if (maxAttempts <= 0) maxAttempts = 3;
    }
}
