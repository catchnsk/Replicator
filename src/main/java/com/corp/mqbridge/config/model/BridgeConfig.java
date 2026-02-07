package com.corp.mqbridge.config.model;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonProperty;
import java.util.List;

/**
 * Root configuration model for MQ Bridge.
 * Mapped from mqbridge-config.yaml.
 */
@JsonIgnoreProperties(ignoreUnknown = true)
public record BridgeConfig(
        @JsonProperty("apiVersion") String apiVersion,
        @JsonProperty("kind") String kind,
        @JsonProperty("global") GlobalConfig global,
        @JsonProperty("mqConnections") List<MqConnectionConfig> mqConnections,
        @JsonProperty("kafkaConnections") List<KafkaConnectionConfig> kafkaConnections,
        @JsonProperty("subscriptions") List<SubscriptionConfig> subscriptions
) {
    public MqConnectionConfig findMqConnection(String id) {
        return mqConnections.stream()
                .filter(c -> c.id().equals(id))
                .findFirst()
                .orElseThrow(() -> new IllegalArgumentException("MQ connection not found: " + id));
    }

    public KafkaConnectionConfig findKafkaConnection(String id) {
        return kafkaConnections.stream()
                .filter(c -> c.id().equals(id))
                .findFirst()
                .orElseThrow(() -> new IllegalArgumentException("Kafka connection not found: " + id));
    }
}
