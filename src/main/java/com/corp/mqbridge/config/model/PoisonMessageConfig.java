package com.corp.mqbridge.config.model;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonProperty;

@JsonIgnoreProperties(ignoreUnknown = true)
public record PoisonMessageConfig(
        @JsonProperty("strategy") String strategy,
        @JsonProperty("backoffRedeliveryCount") int backoffRedeliveryCount
) {
    public PoisonMessageConfig {
        if (strategy == null) strategy = "DLQ_AFTER_RETRIES";
        if (backoffRedeliveryCount <= 0) backoffRedeliveryCount = 5;
    }
}
