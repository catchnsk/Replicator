package com.corp.mqbridge.config.model;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonProperty;
import java.util.List;
import java.util.Map;

@JsonIgnoreProperties(ignoreUnknown = true)
public record TransformConfig(
        @JsonProperty("mode") String mode,
        @JsonProperty("jsonWrap") JsonWrapConfig jsonWrap,
        @JsonProperty("headerMapping") List<HeaderMappingConfig> headerMapping,
        @JsonProperty("valueSchema") SchemaConfig valueSchema,
        @JsonProperty("keySchema") SchemaConfig keySchema,
        @JsonProperty("piiRedaction") PiiRedactionConfig piiRedaction
) {
    public TransformConfig {
        if (mode == null) mode = "passthrough";
    }
}
