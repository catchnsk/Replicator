package com.corp.mqbridge.config.model;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonProperty;

@JsonIgnoreProperties(ignoreUnknown = true)
public record BackoffConfig(
        @JsonProperty("type") String type,
        @JsonProperty("initialDelayMs") long initialDelayMs,
        @JsonProperty("maxDelayMs") long maxDelayMs,
        @JsonProperty("multiplier") double multiplier
) {
    public BackoffConfig {
        if (type == null) type = "exponential";
        if (initialDelayMs <= 0) initialDelayMs = 1000;
        if (maxDelayMs <= 0) maxDelayMs = 30000;
        if (multiplier <= 0) multiplier = 2.0;
    }
}
