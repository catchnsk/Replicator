package com.corp.mqbridge.config.model;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonProperty;

@JsonIgnoreProperties(ignoreUnknown = true)
public record CredentialsConfig(
        @JsonProperty("secretRef") String secretRef,
        @JsonProperty("usernameKey") String usernameKey,
        @JsonProperty("passwordKey") String passwordKey
) {}
