package com.corp.mqbridge.metrics;

import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.binder.MeterBinder;
import jakarta.enterprise.context.ApplicationScoped;

/**
 * Registers custom MQ Bridge metrics with the Micrometer registry.
 * Metrics are exposed via the /q/metrics endpoint (Prometheus format).
 */
@ApplicationScoped
public class BridgeMetrics implements MeterBinder {

    @Override
    public void bindTo(MeterRegistry registry) {
        // Pre-register counters (they'll be incremented by various components)
        // This ensures they appear in /metrics even before first increment.

        // Note: Most metrics are registered lazily by the components that use them
        // (MqListenerTask, DlqManager, etc.) with appropriate labels.
        // This class provides a central place for any additional custom metrics.
    }
}
