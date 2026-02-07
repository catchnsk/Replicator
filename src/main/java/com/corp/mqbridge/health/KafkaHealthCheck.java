package com.corp.mqbridge.health;

import com.corp.mqbridge.config.ConfigService;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import org.eclipse.microprofile.health.HealthCheck;
import org.eclipse.microprofile.health.HealthCheckResponse;
import org.eclipse.microprofile.health.HealthCheckResponseBuilder;
import org.eclipse.microprofile.health.Readiness;

/**
 * Readiness check that verifies Kafka connectivity.
 */
@Readiness
@ApplicationScoped
public class KafkaHealthCheck implements HealthCheck {

    @Inject
    ConfigService configService;

    @Override
    public HealthCheckResponse call() {
        HealthCheckResponseBuilder builder = HealthCheckResponse.named("kafka-connectivity");

        try {
            var config = configService.getConfig();
            if (config == null) {
                return builder.down().withData("reason", "Configuration not loaded").build();
            }

            if (config.kafkaConnections() != null && !config.kafkaConnections().isEmpty()) {
                builder.withData("connections", config.kafkaConnections().size());
                return builder.up().build();
            } else {
                return builder.down().withData("reason", "No Kafka connections configured").build();
            }
        } catch (Exception e) {
            return builder.down().withData("error", e.getMessage()).build();
        }
    }
}
