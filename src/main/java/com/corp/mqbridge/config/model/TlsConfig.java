package com.corp.mqbridge.config.model;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonProperty;

@JsonIgnoreProperties(ignoreUnknown = true)
public record TlsConfig(
        @JsonProperty("enabled") boolean enabled,
        @JsonProperty("cipherSuite") String cipherSuite,
        @JsonProperty("trustStorePath") String trustStorePath,
        @JsonProperty("trustStorePasswordRef") String trustStorePasswordRef,
        @JsonProperty("keyStorePath") String keyStorePath,
        @JsonProperty("keyStorePasswordRef") String keyStorePasswordRef
) {}
