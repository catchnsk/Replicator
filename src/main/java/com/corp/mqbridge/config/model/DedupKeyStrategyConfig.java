package com.corp.mqbridge.config.model;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonProperty;
import java.util.List;

@JsonIgnoreProperties(ignoreUnknown = true)
public record DedupKeyStrategyConfig(
        @JsonProperty("type") String type,
        @JsonProperty("value") String value,
        @JsonProperty("separator") String separator,
        @JsonProperty("components") List<DedupKeyStrategyConfig> components
) {
    public DedupKeyStrategyConfig {
        if (type == null) type = "mqmd_field";
        if (value == null) value = "MessageId";
        if (separator == null) separator = ":";
    }
}
