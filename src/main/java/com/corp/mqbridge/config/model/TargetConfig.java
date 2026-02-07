package com.corp.mqbridge.config.model;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonProperty;

@JsonIgnoreProperties(ignoreUnknown = true)
public record TargetConfig(
        @JsonProperty("kafkaConnectionRef") String kafkaConnectionRef,
        @JsonProperty("topic") String topic,
        @JsonProperty("partitionKeyStrategy") PartitionKeyConfig partitionKeyStrategy
) {}
