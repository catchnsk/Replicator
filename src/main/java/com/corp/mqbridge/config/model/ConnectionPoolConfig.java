package com.corp.mqbridge.config.model;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonProperty;

@JsonIgnoreProperties(ignoreUnknown = true)
public record ConnectionPoolConfig(
        @JsonProperty("maxConnections") int maxConnections,
        @JsonProperty("idleTimeoutSeconds") int idleTimeoutSeconds,
        @JsonProperty("reconnectDelayMs") long reconnectDelayMs,
        @JsonProperty("reconnectMaxAttempts") int reconnectMaxAttempts
) {
    public ConnectionPoolConfig {
        if (maxConnections <= 0) maxConnections = 10;
        if (idleTimeoutSeconds <= 0) idleTimeoutSeconds = 300;
        if (reconnectDelayMs <= 0) reconnectDelayMs = 5000;
    }
}
