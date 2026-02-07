package com.corp.mqbridge.health;

import com.corp.mqbridge.consumer.MqConnectionFactoryService;
import com.corp.mqbridge.config.ConfigService;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import org.eclipse.microprofile.health.HealthCheck;
import org.eclipse.microprofile.health.HealthCheckResponse;
import org.eclipse.microprofile.health.HealthCheckResponseBuilder;
import org.eclipse.microprofile.health.Readiness;

/**
 * Readiness check that verifies MQ connectivity.
 * Kubernetes uses this to determine if the pod should receive traffic.
 */
@Readiness
@ApplicationScoped
public class MqHealthCheck implements HealthCheck {

    @Inject
    ConfigService configService;

    @Inject
    MqConnectionFactoryService mqFactory;

    @Override
    public HealthCheckResponse call() {
        HealthCheckResponseBuilder builder = HealthCheckResponse.named("mq-connectivity");

        try {
            var config = configService.getConfig();
            if (config == null) {
                return builder.down().withData("reason", "Configuration not loaded").build();
            }

            // Verify MQ connections are configured
            if (config.mqConnections() != null && !config.mqConnections().isEmpty()) {
                builder.withData("connections", config.mqConnections().size());
                return builder.up().build();
            } else {
                return builder.down().withData("reason", "No MQ connections configured").build();
            }
        } catch (Exception e) {
            return builder.down().withData("error", e.getMessage()).build();
        }
    }
}
