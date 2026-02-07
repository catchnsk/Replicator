package com.corp.mqbridge.config.model;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonProperty;

@JsonIgnoreProperties(ignoreUnknown = true)
public record ErrorHandlingConfig(
        @JsonProperty("retryPolicy") RetryPolicyConfig retryPolicy,
        @JsonProperty("poisonMessage") PoisonMessageConfig poisonMessage,
        @JsonProperty("dlq") DlqConfig dlq
) {}
