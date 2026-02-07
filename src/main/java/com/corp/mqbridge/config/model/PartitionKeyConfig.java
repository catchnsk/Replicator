package com.corp.mqbridge.config.model;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonProperty;
import java.util.List;

@JsonIgnoreProperties(ignoreUnknown = true)
public record PartitionKeyConfig(
        @JsonProperty("type") String type,
        @JsonProperty("value") String value,
        @JsonProperty("separator") String separator,
        @JsonProperty("components") List<PartitionKeyConfig> components
) {
    public PartitionKeyConfig {
        if (type == null) type = "header";
        if (separator == null) separator = ":";
    }
}
