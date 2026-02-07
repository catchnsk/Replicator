package com.corp.mqbridge.config.model;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonProperty;

@JsonIgnoreProperties(ignoreUnknown = true)
public record DeliveryConfig(
        @JsonProperty("mode") String mode
) {
    public DeliveryConfig {
        if (mode == null) mode = "at_least_once";
    }

    public boolean isExactlyOnce() {
        return "exactly_once_kafka_txn".equals(mode);
    }
}
