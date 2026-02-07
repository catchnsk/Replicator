package com.corp.mqbridge.consumer;

import com.corp.mqbridge.config.model.BridgeConfig;
import com.corp.mqbridge.config.model.SubscriptionConfig;
import com.corp.mqbridge.dedup.DedupStore;
import com.corp.mqbridge.dedup.InMemoryDedupStore;
import com.corp.mqbridge.dlq.DlqManager;
import com.corp.mqbridge.producer.KafkaProducerPool;
import com.corp.mqbridge.routing.Router;
import com.corp.mqbridge.transform.TransformerFactory;
import io.micrometer.core.instrument.MeterRegistry;
import io.opentelemetry.api.trace.Tracer;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import org.jboss.logging.Logger;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

/**
 * Manages the lifecycle of all subscription listener tasks.
 * Uses Java 21 virtual threads for lightweight, high-concurrency message processing.
 */
@ApplicationScoped
public class SubscriptionManager {

    private static final Logger LOG = Logger.getLogger(SubscriptionManager.class);

    private final MqConnectionFactoryService mqFactory;
    private final Router router;
    private final TransformerFactory transformerFactory;
    private final KafkaProducerPool kafkaPool;
    private final DlqManager dlqManager;
    private final MeterRegistry metrics;
    private final Tracer tracer;

    private final Map<String, SubscriptionState> subscriptions = new ConcurrentHashMap<>();
    private ExecutorService virtualThreadExecutor;

    @Inject
    public SubscriptionManager(MqConnectionFactoryService mqFactory,
                               Router router,
                               TransformerFactory transformerFactory,
                               KafkaProducerPool kafkaPool,
                               DlqManager dlqManager,
                               MeterRegistry metrics,
                               Tracer tracer) {
        this.mqFactory = mqFactory;
        this.router = router;
        this.transformerFactory = transformerFactory;
        this.kafkaPool = kafkaPool;
        this.dlqManager = dlqManager;
        this.metrics = metrics;
        this.tracer = tracer;
    }

    /**
     * Start all subscriptions defined in the configuration.
     */
    public void startAll(BridgeConfig config) {
        virtualThreadExecutor = Executors.newVirtualThreadPerTaskExecutor();

        for (SubscriptionConfig subConfig : config.subscriptions()) {
            startSubscription(subConfig);
        }

        LOG.infof("All subscriptions started: %d total, %d virtual threads",
                subscriptions.size(),
                subscriptions.values().stream().mapToInt(s -> s.tasks.size()).sum());
    }

    /**
     * Start a single subscription with its configured concurrency.
     */
    public void startSubscription(SubscriptionConfig subConfig) {
        LOG.infof("Starting subscription: id=%s, queue=%s, concurrency=%d",
                subConfig.id(), subConfig.queue(), subConfig.concurrency());

        // Create dedup store per subscription
        DedupStore dedupStore = null;
        if (subConfig.idempotency() != null && subConfig.idempotency().enabled()) {
            dedupStore = new InMemoryDedupStore(subConfig.idempotency().dedupWindowMinutes());
            LOG.infof("Dedup store initialized for subscription %s: window=%d min",
                    subConfig.id(), subConfig.idempotency().dedupWindowMinutes());
        }

        // Spawn virtual threads based on concurrency setting
        List<MqListenerTask> tasks = new ArrayList<>();
        for (int i = 0; i < subConfig.concurrency(); i++) {
            MqListenerTask task = new MqListenerTask(
                    subConfig, mqFactory, router, transformerFactory,
                    kafkaPool, dlqManager, dedupStore, metrics, tracer, i
            );
            tasks.add(task);
            virtualThreadExecutor.submit(task);
        }

        subscriptions.put(subConfig.id(), new SubscriptionState(subConfig, tasks, dedupStore));
    }

    /**
     * Stop a specific subscription gracefully.
     */
    public void stopSubscription(String subscriptionId) {
        SubscriptionState state = subscriptions.remove(subscriptionId);
        if (state != null) {
            LOG.infof("Stopping subscription: %s", subscriptionId);
            state.tasks.forEach(MqListenerTask::stop);
        }
    }

    /**
     * Stop all subscriptions gracefully.
     */
    public void stopAll(int gracePeriodSeconds) {
        LOG.info("Stopping all subscriptions...");

        // Signal all tasks to stop
        subscriptions.values().forEach(state ->
                state.tasks.forEach(MqListenerTask::stop));

        // Shutdown executor
        if (virtualThreadExecutor != null) {
            virtualThreadExecutor.shutdown();
            try {
                if (!virtualThreadExecutor.awaitTermination(gracePeriodSeconds, TimeUnit.SECONDS)) {
                    LOG.warn("Forcing shutdown of remaining virtual threads");
                    virtualThreadExecutor.shutdownNow();
                }
            } catch (InterruptedException e) {
                virtualThreadExecutor.shutdownNow();
                Thread.currentThread().interrupt();
            }
        }

        subscriptions.clear();
        LOG.info("All subscriptions stopped");
    }

    /**
     * Get the status of all subscriptions.
     */
    public Map<String, SubscriptionStatus> getStatus() {
        Map<String, SubscriptionStatus> statusMap = new ConcurrentHashMap<>();
        subscriptions.forEach((id, state) -> {
            long activeThreads = state.tasks.stream().filter(MqListenerTask::isRunning).count();
            statusMap.put(id, new SubscriptionStatus(
                    id,
                    state.config.queue(),
                    activeThreads > 0 ? "ACTIVE" : "STOPPED",
                    (int) activeThreads,
                    state.config.concurrency()
            ));
        });
        return statusMap;
    }

    // ── Inner Types ────────────────────────────────────────

    private record SubscriptionState(
            SubscriptionConfig config,
            List<MqListenerTask> tasks,
            DedupStore dedupStore
    ) {}

    public record SubscriptionStatus(
            String subscriptionId,
            String queue,
            String status,
            int activeThreads,
            int configuredConcurrency
    ) {}
}
