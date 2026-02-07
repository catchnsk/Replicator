package com.corp.mqbridge.config.model;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonProperty;

@JsonIgnoreProperties(ignoreUnknown = true)
public record SchemaConfig(
        @JsonProperty("format") String format,
        @JsonProperty("subjectNameStrategy") String subjectNameStrategy,
        @JsonProperty("schemaId") Integer schemaId
) {
    public SchemaConfig {
        if (format == null) format = "NONE";
    }
}
