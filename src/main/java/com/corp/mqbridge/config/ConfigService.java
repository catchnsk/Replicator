package com.corp.mqbridge.config;

import com.corp.mqbridge.config.model.BridgeConfig;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.dataformat.yaml.YAMLFactory;
import io.micrometer.core.instrument.MeterRegistry;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.event.Event;
import jakarta.inject.Inject;
import org.eclipse.microprofile.config.inject.ConfigProperty;
import org.jboss.logging.Logger;

import java.io.IOException;
import java.io.InputStream;
import java.nio.file.*;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Manages the lifecycle of the bridge configuration.
 * Supports initial loading, validation, and hot-reload via file watcher or API trigger.
 */
@ApplicationScoped
public class ConfigService {

    private static final Logger LOG = Logger.getLogger(ConfigService.class);

    private final ObjectMapper yamlMapper;
    private final AtomicReference<BridgeConfig> currentConfig = new AtomicReference<>();
    private final MeterRegistry meterRegistry;
    private final Event<ConfigReloadEvent> configReloadEvent;

    @ConfigProperty(name = "mqbridge.config.path", defaultValue = "/config/mqbridge-config.yaml")
    String configPath;

    @Inject
    public ConfigService(MeterRegistry meterRegistry, Event<ConfigReloadEvent> configReloadEvent) {
        this.meterRegistry = meterRegistry;
        this.configReloadEvent = configReloadEvent;
        this.yamlMapper = new ObjectMapper(new YAMLFactory())
                .configure(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES, false)
                .findAndRegisterModules();
    }

    /**
     * Load configuration from the configured file path.
     */
    public BridgeConfig load() {
        LOG.infof("Loading configuration from: %s", configPath);
        try {
            Path path = Path.of(configPath);
            BridgeConfig config;
            if (Files.exists(path)) {
                config = yamlMapper.readValue(path.toFile(), BridgeConfig.class);
            } else {
                // Try classpath
                try (InputStream is = Thread.currentThread().getContextClassLoader()
                        .getResourceAsStream("mqbridge-config.yaml")) {
                    if (is == null) {
                        throw new IllegalStateException(
                                "Config file not found at " + configPath + " or on classpath");
                    }
                    config = yamlMapper.readValue(is, BridgeConfig.class);
                }
            }
            validate(config);
            currentConfig.set(config);
            LOG.infof("Configuration loaded successfully: %d MQ connections, %d Kafka connections, %d subscriptions",
                    config.mqConnections().size(),
                    config.kafkaConnections().size(),
                    config.subscriptions().size());
            return config;
        } catch (IOException e) {
            LOG.errorf(e, "Failed to load configuration from: %s", configPath);
            throw new ConfigurationException("Failed to load config", e);
        }
    }

    /**
     * Reload configuration and fire change event.
     */
    public ConfigReloadResult reload() {
        LOG.info("Reloading configuration...");
        try {
            BridgeConfig oldConfig = currentConfig.get();
            BridgeConfig newConfig = load();
            meterRegistry.counter("mqbridge_config_reload_total", "status", "success").increment();
            configReloadEvent.fire(new ConfigReloadEvent(oldConfig, newConfig));
            return new ConfigReloadResult(true, "Configuration reloaded successfully", null);
        } catch (Exception e) {
            LOG.error("Configuration reload failed", e);
            meterRegistry.counter("mqbridge_config_reload_total", "status", "failure").increment();
            return new ConfigReloadResult(false, "Reload failed: " + e.getMessage(), e);
        }
    }

    /**
     * Validate a configuration without applying it.
     */
    public ConfigValidationResult validate(String yamlContent) {
        try {
            BridgeConfig config = yamlMapper.readValue(yamlContent, BridgeConfig.class);
            validate(config);
            return new ConfigValidationResult(true, null);
        } catch (Exception e) {
            return new ConfigValidationResult(false, e.getMessage());
        }
    }

    /**
     * Validate config constraints.
     */
    public void validate(BridgeConfig config) {
        if (config.mqConnections() == null || config.mqConnections().isEmpty()) {
            throw new ConfigurationException("At least one MQ connection is required");
        }
        if (config.kafkaConnections() == null || config.kafkaConnections().isEmpty()) {
            throw new ConfigurationException("At least one Kafka connection is required");
        }
        if (config.subscriptions() == null || config.subscriptions().isEmpty()) {
            throw new ConfigurationException("At least one subscription is required");
        }

        // Validate all refs resolve
        for (var sub : config.subscriptions()) {
            config.findMqConnection(sub.mqConnectionRef());
            if (sub.routing() != null && sub.routing().rules() != null) {
                for (var rule : sub.routing().rules()) {
                    for (var target : rule.targets()) {
                        config.findKafkaConnection(target.kafkaConnectionRef());
                    }
                }
            }
            if (sub.errorHandling() != null && sub.errorHandling().dlq() != null
                    && sub.errorHandling().dlq().kafkaConnectionRef() != null) {
                config.findKafkaConnection(sub.errorHandling().dlq().kafkaConnectionRef());
            }
        }
    }

    public BridgeConfig getConfig() {
        return currentConfig.get();
    }

    /**
     * Parse YAML content into a BridgeConfig (used by validation endpoint).
     */
    public BridgeConfig parse(String yamlContent) throws IOException {
        return yamlMapper.readValue(yamlContent, BridgeConfig.class);
    }

    // ── Inner Types ────────────────────────────────────────────────────

    public record ConfigReloadEvent(BridgeConfig oldConfig, BridgeConfig newConfig) {}

    public record ConfigReloadResult(boolean success, String message, Exception error) {}

    public record ConfigValidationResult(boolean valid, String error) {}

    public static class ConfigurationException extends RuntimeException {
        public ConfigurationException(String message) { super(message); }
        public ConfigurationException(String message, Throwable cause) { super(message, cause); }
    }
}
