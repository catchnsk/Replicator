package com.corp.mqbridge.config.model;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonProperty;

@JsonIgnoreProperties(ignoreUnknown = true)
public record SubscriptionConfig(
        @JsonProperty("id") String id,
        @JsonProperty("mqConnectionRef") String mqConnectionRef,
        @JsonProperty("queue") String queue,
        @JsonProperty("concurrency") int concurrency,
        @JsonProperty("prefetch") int prefetch,
        @JsonProperty("batchSize") int batchSize,
        @JsonProperty("messageSelector") String messageSelector,
        @JsonProperty("receiveTimeoutMs") long receiveTimeoutMs,
        @JsonProperty("transacted") boolean transacted,
        @JsonProperty("routing") RoutingConfig routing,
        @JsonProperty("transform") TransformConfig transform,
        @JsonProperty("errorHandling") ErrorHandlingConfig errorHandling,
        @JsonProperty("idempotency") IdempotencyConfig idempotency,
        @JsonProperty("ordering") OrderingConfig ordering,
        @JsonProperty("delivery") DeliveryConfig delivery
) {
    public SubscriptionConfig {
        if (concurrency <= 0) concurrency = 1;
        if (prefetch <= 0) prefetch = 10;
        if (batchSize <= 0) batchSize = 1;
        if (receiveTimeoutMs <= 0) receiveTimeoutMs = 5000;
    }
}
