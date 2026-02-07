package com.corp.mqbridge.producer;

import io.opentelemetry.context.propagation.TextMapSetter;
import org.apache.kafka.common.header.Headers;

import java.nio.charset.StandardCharsets;

/**
 * OpenTelemetry TextMapSetter implementation for Kafka record headers.
 * Used to propagate trace context (traceparent, tracestate) to Kafka messages.
 */
public enum KafkaHeaderSetter implements TextMapSetter<Headers> {
    INSTANCE;

    @Override
    public void set(Headers carrier, String key, String value) {
        if (carrier != null && key != null && value != null) {
            carrier.remove(key);
            carrier.add(key, value.getBytes(StandardCharsets.UTF_8));
        }
    }
}
