package com.corp.mqbridge.config.model;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonProperty;

@JsonIgnoreProperties(ignoreUnknown = true)
public record MqConnectionConfig(
        @JsonProperty("id") String id,
        @JsonProperty("host") String host,
        @JsonProperty("port") int port,
        @JsonProperty("channel") String channel,
        @JsonProperty("queueManager") String queueManager,
        @JsonProperty("transportType") String transportType,
        @JsonProperty("credentials") CredentialsConfig credentials,
        @JsonProperty("tls") TlsConfig tls,
        @JsonProperty("connectionPool") ConnectionPoolConfig connectionPool
) {
    public MqConnectionConfig {
        if (transportType == null) transportType = "CLIENT";
        if (port <= 0) port = 1414;
    }
}
