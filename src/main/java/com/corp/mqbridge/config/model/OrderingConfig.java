package com.corp.mqbridge.config.model;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonProperty;

@JsonIgnoreProperties(ignoreUnknown = true)
public record OrderingConfig(
        @JsonProperty("guarantee") String guarantee
) {
    public OrderingConfig {
        if (guarantee == null) guarantee = "none";
    }
}
