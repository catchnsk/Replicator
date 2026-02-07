package com.corp.mqbridge.config.model;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonProperty;
import java.util.List;

@JsonIgnoreProperties(ignoreUnknown = true)
public record RoutingRule(
        @JsonProperty("id") String id,
        @JsonProperty("condition") ConditionConfig condition,
        @JsonProperty("targets") List<TargetConfig> targets
) {}
