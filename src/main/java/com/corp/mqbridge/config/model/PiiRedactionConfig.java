package com.corp.mqbridge.config.model;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonProperty;
import java.util.List;

@JsonIgnoreProperties(ignoreUnknown = true)
public record PiiRedactionConfig(
        @JsonProperty("enabled") boolean enabled,
        @JsonProperty("algorithm") String algorithm,
        @JsonProperty("fields") List<String> fields
) {
    public PiiRedactionConfig {
        if (algorithm == null) algorithm = "SHA256";
    }
}
