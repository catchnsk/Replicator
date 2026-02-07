package com.corp.mqbridge.config.model;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonProperty;

@JsonIgnoreProperties(ignoreUnknown = true)
public record DlqConfig(
        @JsonProperty("type") String type,
        @JsonProperty("kafkaTopic") String kafkaTopic,
        @JsonProperty("kafkaConnectionRef") String kafkaConnectionRef,
        @JsonProperty("mqQueue") String mqQueue,
        @JsonProperty("includeErrorMetadata") boolean includeErrorMetadata
) {
    public DlqConfig {
        if (type == null) type = "kafka";
        if (kafkaTopic == null) kafkaTopic = "mq-bridge.dlq";
    }
}
