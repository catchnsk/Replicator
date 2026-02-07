package com.corp.mqbridge.routing;

import com.corp.mqbridge.config.model.PartitionKeyConfig;
import com.corp.mqbridge.config.model.TargetConfig;

/**
 * Represents a routing decision made by the Router.
 * Contains the target topic, kafka connection, and the route that matched.
 */
public record RoutingDecision(
        String routeId,
        String kafkaConnectionRef,
        String topic,
        PartitionKeyConfig partitionKeyStrategy,
        String matchReason
) {
    public static RoutingDecision from(String routeId, TargetConfig target, String reason) {
        return new RoutingDecision(
                routeId,
                target.kafkaConnectionRef(),
                target.topic(),
                target.partitionKeyStrategy(),
                reason
        );
    }
}
