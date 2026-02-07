package com.corp.mqbridge.config.model;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonProperty;
import java.util.List;

@JsonIgnoreProperties(ignoreUnknown = true)
public record RoutingConfig(
        @JsonProperty("multiMatch") boolean multiMatch,
        @JsonProperty("defaultAction") String defaultAction,
        @JsonProperty("rules") List<RoutingRule> rules
) {
    public RoutingConfig {
        if (defaultAction == null) defaultAction = "DLQ";
    }
}
