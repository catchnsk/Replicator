package com.corp.mqbridge.config.model;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonProperty;
import java.util.List;

@JsonIgnoreProperties(ignoreUnknown = true)
public record ConditionConfig(
        @JsonProperty("type") String type,
        @JsonProperty("headerName") String headerName,
        @JsonProperty("expression") String expression,
        @JsonProperty("operator") String operator,
        @JsonProperty("value") String value,
        @JsonProperty("values") List<String> values,
        @JsonProperty("conditions") List<ConditionConfig> conditions
) {
    public ConditionConfig {
        if (type == null) type = "always";
    }
}
