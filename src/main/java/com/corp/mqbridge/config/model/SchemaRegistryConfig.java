package com.corp.mqbridge.config.model;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonProperty;

@JsonIgnoreProperties(ignoreUnknown = true)
public record SchemaRegistryConfig(
        @JsonProperty("url") String url,
        @JsonProperty("credentials") CredentialsConfig credentials
) {}
