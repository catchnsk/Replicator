package com.corp.mqbridge.config.model;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonProperty;

@JsonIgnoreProperties(ignoreUnknown = true)
public record IdempotencyConfig(
        @JsonProperty("enabled") boolean enabled,
        @JsonProperty("dedupKeyStrategy") DedupKeyStrategyConfig dedupKeyStrategy,
        @JsonProperty("dedupWindowMinutes") int dedupWindowMinutes,
        @JsonProperty("dedupStore") String dedupStore
) {
    public IdempotencyConfig {
        if (dedupWindowMinutes <= 0) dedupWindowMinutes = 60;
        if (dedupStore == null) dedupStore = "in_memory";
    }
}
