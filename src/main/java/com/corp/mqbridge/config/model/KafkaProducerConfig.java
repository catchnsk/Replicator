package com.corp.mqbridge.config.model;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonProperty;

@JsonIgnoreProperties(ignoreUnknown = true)
public record KafkaProducerConfig(
        @JsonProperty("acks") String acks,
        @JsonProperty("idempotent") boolean idempotent,
        @JsonProperty("maxInFlightPerConnection") int maxInFlightPerConnection,
        @JsonProperty("batchSizeBytes") int batchSizeBytes,
        @JsonProperty("lingerMs") int lingerMs,
        @JsonProperty("compressionType") String compressionType,
        @JsonProperty("retries") int retries,
        @JsonProperty("deliveryTimeoutMs") long deliveryTimeoutMs,
        @JsonProperty("transactionalId") String transactionalId
) {
    public KafkaProducerConfig {
        if (acks == null) acks = "all";
        if (maxInFlightPerConnection <= 0) maxInFlightPerConnection = 5;
        if (batchSizeBytes <= 0) batchSizeBytes = 65536;
        if (lingerMs < 0) lingerMs = 10;
        if (compressionType == null) compressionType = "lz4";
        if (deliveryTimeoutMs <= 0) deliveryTimeoutMs = 120000;
    }
}
