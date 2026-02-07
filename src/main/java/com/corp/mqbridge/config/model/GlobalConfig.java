package com.corp.mqbridge.config.model;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonProperty;

@JsonIgnoreProperties(ignoreUnknown = true)
public record GlobalConfig(
        @JsonProperty("instanceId") String instanceId,
        @JsonProperty("logLevel") String logLevel,
        @JsonProperty("metricsPort") int metricsPort,
        @JsonProperty("adminPort") int adminPort,
        @JsonProperty("shutdownGracePeriodSeconds") int shutdownGracePeriodSeconds,
        @JsonProperty("configReloadStrategy") String configReloadStrategy
) {
    public GlobalConfig {
        if (instanceId == null) instanceId = "mq-bridge-default";
        if (logLevel == null) logLevel = "INFO";
        if (metricsPort <= 0) metricsPort = 9090;
        if (adminPort <= 0) adminPort = 8080;
        if (shutdownGracePeriodSeconds <= 0) shutdownGracePeriodSeconds = 30;
        if (configReloadStrategy == null) configReloadStrategy = "hot";
    }
}
