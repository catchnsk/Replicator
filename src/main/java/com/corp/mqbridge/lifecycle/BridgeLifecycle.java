package com.corp.mqbridge.lifecycle;

import com.corp.mqbridge.config.ConfigService;
import com.corp.mqbridge.config.model.BridgeConfig;
import com.corp.mqbridge.consumer.MqConnectionFactoryService;
import com.corp.mqbridge.consumer.SubscriptionManager;
import com.corp.mqbridge.dlq.DlqManager;
import com.corp.mqbridge.producer.KafkaProducerPool;
import io.quarkus.runtime.ShutdownEvent;
import io.quarkus.runtime.StartupEvent;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.event.Observes;
import jakarta.inject.Inject;
import org.jboss.logging.Logger;

/**
 * Orchestrates the full application lifecycle:
 * 1. Load configuration
 * 2. Initialize MQ connection factories
 * 3. Initialize Kafka producer pool
 * 4. Initialize DLQ manager
 * 5. Start all subscription listeners on virtual threads
 *
 * On shutdown:
 * 1. Stop all listeners (graceful drain)
 * 2. Close Kafka producers (flush pending records)
 * 3. Close MQ connections
 */
@ApplicationScoped
public class BridgeLifecycle {

    private static final Logger LOG = Logger.getLogger(BridgeLifecycle.class);

    @Inject
    ConfigService configService;

    @Inject
    MqConnectionFactoryService mqFactory;

    @Inject
    KafkaProducerPool kafkaPool;

    @Inject
    DlqManager dlqManager;

    @Inject
    SubscriptionManager subscriptionManager;

    void onStart(@Observes StartupEvent event) {
        LOG.info("═══════════════════════════════════════════════════════");
        LOG.info("  MQ Kafka Bridge — Starting up");
        LOG.info("═══════════════════════════════════════════════════════");

        try {
            // 1. Load and validate configuration
            BridgeConfig config = configService.load();
            LOG.infof("Instance ID: %s", config.global().instanceId());

            // 2. Initialize MQ connection factories
            mqFactory.initialize(config);

            // 3. Initialize Kafka producer pool
            kafkaPool.initialize(config);

            // 4. Initialize Kafka transactions if any subscription uses exactly-once
            for (var sub : config.subscriptions()) {
                if (sub.delivery() != null && sub.delivery().isExactlyOnce()) {
                    for (var rule : sub.routing().rules()) {
                        for (var target : rule.targets()) {
                            kafkaPool.initTransactions(target.kafkaConnectionRef());
                        }
                    }
                }
            }

            // 5. Initialize DLQ manager
            dlqManager.initialize(config);

            // 6. Start all subscription listeners
            subscriptionManager.startAll(config);

            LOG.info("═══════════════════════════════════════════════════════");
            LOG.infof("  MQ Kafka Bridge — Started successfully");
            LOG.infof("  Subscriptions: %d", config.subscriptions().size());
            LOG.infof("  MQ connections: %d", config.mqConnections().size());
            LOG.infof("  Kafka connections: %d", config.kafkaConnections().size());
            LOG.info("═══════════════════════════════════════════════════════");

        } catch (Exception e) {
            LOG.errorf(e, "FATAL: Failed to start MQ Kafka Bridge");
            throw new RuntimeException("Startup failed", e);
        }
    }

    void onStop(@Observes ShutdownEvent event) {
        LOG.info("MQ Kafka Bridge — Shutting down...");

        int gracePeriod = 30;
        var config = configService.getConfig();
        if (config != null && config.global() != null) {
            gracePeriod = config.global().shutdownGracePeriodSeconds();
        }

        try {
            // 1. Stop all subscription listeners (drain in-flight messages)
            subscriptionManager.stopAll(gracePeriod);

            // 2. Close Kafka producers (flush pending records)
            kafkaPool.shutdown();

            // 3. Close MQ connections
            mqFactory.shutdown();

            LOG.info("MQ Kafka Bridge — Shutdown complete");

        } catch (Exception e) {
            LOG.error("Error during shutdown", e);
        }
    }
}
