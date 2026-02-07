package com.corp.mqbridge.transform;

import com.corp.mqbridge.config.model.TransformConfig;
import com.corp.mqbridge.routing.RoutingDecision;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.jms.Message;
import org.apache.kafka.clients.producer.ProducerRecord;

/**
 * Factory for creating message transformers based on configuration.
 */
@ApplicationScoped
public class TransformerFactory {

    /**
     * Create a transformer for the given configuration and routing decision.
     */
    public MessageTransformer create(TransformConfig config, RoutingDecision decision) {
        if (config == null) {
            return new PassthroughTransformer(decision);
        }

        return switch (config.mode()) {
            case "json_wrap" -> new JsonWrapTransformer(config, decision);
            case "passthrough" -> new PassthroughTransformer(decision);
            default -> new PassthroughTransformer(decision);
        };
    }
}
