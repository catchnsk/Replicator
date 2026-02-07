package com.corp.mqbridge.consumer;

import com.corp.mqbridge.config.model.SubscriptionConfig;
import com.corp.mqbridge.dedup.DedupKeyExtractor;
import com.corp.mqbridge.dedup.DedupStore;
import com.corp.mqbridge.dlq.DlqManager;
import com.corp.mqbridge.producer.KafkaHeaderSetter;
import com.corp.mqbridge.producer.KafkaProducerPool;
import com.corp.mqbridge.routing.Router;
import com.corp.mqbridge.routing.RoutingDecision;
import com.corp.mqbridge.transform.MessageTransformer;
import com.corp.mqbridge.transform.TransformerFactory;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import io.opentelemetry.api.trace.Span;
import io.opentelemetry.api.trace.StatusCode;
import io.opentelemetry.api.trace.Tracer;
import io.opentelemetry.context.Context;
import io.opentelemetry.context.Scope;
import jakarta.jms.Connection;
import jakarta.jms.JMSException;
import jakarta.jms.Message;
import jakarta.jms.MessageConsumer;
import jakarta.jms.Session;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.jboss.logging.Logger;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

/**
 * Core message processing loop — runs on a virtual thread per subscription concurrency slot.
 * Each instance owns its own JMS Session (transacted) and MessageConsumer.
 * KafkaProducer is shared (thread-safe) across all instances.
 */
public class MqListenerTask implements Runnable {

    private static final Logger LOG = Logger.getLogger(MqListenerTask.class);

    private final SubscriptionConfig config;
    private final MqConnectionFactoryService mqFactory;
    private final Router router;
    private final TransformerFactory transformerFactory;
    private final KafkaProducerPool kafkaPool;
    private final DlqManager dlqManager;
    private final DedupStore dedupStore;
    private final MeterRegistry metrics;
    private final Tracer tracer;
    private final int threadIndex;

    private volatile boolean running = true;
    private Connection connection;
    private Session session;
    private MessageConsumer consumer;

    public MqListenerTask(SubscriptionConfig config,
                          MqConnectionFactoryService mqFactory,
                          Router router,
                          TransformerFactory transformerFactory,
                          KafkaProducerPool kafkaPool,
                          DlqManager dlqManager,
                          DedupStore dedupStore,
                          MeterRegistry metrics,
                          Tracer tracer,
                          int threadIndex) {
        this.config = config;
        this.mqFactory = mqFactory;
        this.router = router;
        this.transformerFactory = transformerFactory;
        this.kafkaPool = kafkaPool;
        this.dlqManager = dlqManager;
        this.dedupStore = dedupStore;
        this.metrics = metrics;
        this.tracer = tracer;
        this.threadIndex = threadIndex;
    }

    @Override
    public void run() {
        String threadName = "mq-listener-" + config.id() + "-" + threadIndex;
        Thread.currentThread().setName(threadName);

        LOG.infof("Listener starting: subscription=%s, queue=%s, thread=%d",
                config.id(), config.queue(), threadIndex);

        while (running) {
            try {
                ensureConnected();
                processMessages();
            } catch (JMSException e) {
                LOG.errorf(e, "JMS error on subscription %s thread %d, reconnecting...",
                        config.id(), threadIndex);
                closeQuietly();
                if (running) {
                    sleepBeforeReconnect();
                }
            } catch (Exception e) {
                LOG.errorf(e, "Unexpected error on subscription %s thread %d",
                        config.id(), threadIndex);
                closeQuietly();
                if (running) {
                    sleepBeforeReconnect();
                }
            }
        }

        closeQuietly();
        LOG.infof("Listener stopped: subscription=%s, thread=%d", config.id(), threadIndex);
    }

    private void ensureConnected() throws JMSException {
        if (connection == null) {
            connection = mqFactory.createConnection(config.mqConnectionRef());
            session = connection.createSession(config.transacted(), Session.SESSION_TRANSACTED);
            consumer = session.createConsumer(
                    session.createQueue(config.queue()),
                    config.messageSelector()
            );
            LOG.infof("Connected to MQ: subscription=%s, queue=%s, thread=%d",
                    config.id(), config.queue(), threadIndex);

            metrics.gauge("mqbridge_mq_consumer_threads_active",
                    io.micrometer.core.instrument.Tags.of("queue", config.queue()),
                    this, t -> t.running ? 1 : 0);
        }
    }

    private void processMessages() throws JMSException {
        while (running) {
            // Receive message (blocks up to timeout)
            Message mqMessage = consumer.receive(config.receiveTimeoutMs());
            if (mqMessage == null) continue;

            Span span = tracer.spanBuilder("mqbridge.process")
                    .setAttribute("mq.queue", config.queue())
                    .setAttribute("subscription.id", config.id())
                    .startSpan();

            try (Scope scope = span.makeCurrent()) {
                Timer.Sample timer = Timer.start(metrics);
                processMessage(mqMessage, span);
                timer.stop(Timer.builder("mqbridge_message_processing_duration_seconds")
                        .tag("queue", config.queue())
                        .tag("subscription_id", config.id())
                        .register(metrics));
            } catch (Exception e) {
                span.setStatus(StatusCode.ERROR, e.getMessage());
                span.recordException(e);
                handleProcessingError(mqMessage, e);
            } finally {
                span.end();
            }
        }
    }

    private void processMessage(Message mqMessage, Span span) throws JMSException {
        String messageId = mqMessage.getJMSMessageID();
        String correlationId = mqMessage.getJMSCorrelationID();

        span.setAttribute("mq.messageId", messageId != null ? messageId : "");
        span.setAttribute("mq.correlationId", correlationId != null ? correlationId : "");

        metrics.counter("mqbridge_messages_consumed_total",
                "queue", config.queue(),
                "subscription_id", config.id()
        ).increment();

        // Check poison message threshold
        int redeliveryCount = getRedeliveryCount(mqMessage);
        if (config.errorHandling() != null && config.errorHandling().poisonMessage() != null
                && redeliveryCount > config.errorHandling().poisonMessage().backoffRedeliveryCount()) {
            LOG.warnf("Poison message detected: messageId=%s, redeliveryCount=%d",
                    messageId, redeliveryCount);
            dlqManager.send(mqMessage, "POISON_MESSAGE_THRESHOLD",
                    "Redelivery count " + redeliveryCount + " exceeds threshold", config);
            session.commit();
            return;
        }

        // Idempotency check
        if (config.idempotency() != null && config.idempotency().enabled() && dedupStore != null) {
            String dedupKey = DedupKeyExtractor.extract(mqMessage, config.idempotency());
            if (dedupKey != null && dedupStore.exists(dedupKey)) {
                LOG.infof("Duplicate suppressed: dedupKey=%s", dedupKey);
                metrics.counter("mqbridge_dedup_hits_total", "queue", config.queue()).increment();
                session.commit();
                return;
            }
        }

        // Route
        List<RoutingDecision> decisions = router.evaluate(mqMessage, config.routing());

        if (decisions.isEmpty()) {
            handleNoRoute(mqMessage);
            return;
        }

        // Transform & publish for each matched route
        boolean useTransaction = config.delivery() != null && config.delivery().isExactlyOnce();
        List<Future<RecordMetadata>> futures = new ArrayList<>();
        List<RoutingDecision> sentDecisions = new ArrayList<>();

        if (useTransaction) {
            // Get producer for first decision (assumes single Kafka connection for txn)
            KafkaProducer<byte[], byte[]> producer = kafkaPool.get(decisions.get(0).kafkaConnectionRef());
            producer.beginTransaction();
        }

        try {
            for (RoutingDecision decision : decisions) {
                MessageTransformer transformer = transformerFactory.create(config.transform(), decision);
                ProducerRecord<byte[], byte[]> record = transformer.transform(mqMessage);

                // Inject trace context into Kafka headers
                io.opentelemetry.api.GlobalOpenTelemetry.getPropagators()
                        .getTextMapPropagator()
                        .inject(Context.current(), record.headers(), KafkaHeaderSetter.INSTANCE);

                KafkaProducer<byte[], byte[]> producer = kafkaPool.get(decision.kafkaConnectionRef());
                futures.add(producer.send(record));
                sentDecisions.add(decision);
            }

            // Await all Kafka acknowledgments
            boolean allSuccess = true;
            for (int i = 0; i < futures.size(); i++) {
                try {
                    RecordMetadata metadata = futures.get(i).get(
                            30, TimeUnit.SECONDS
                    );
                    span.setAttribute("kafka.topic." + i, metadata.topic());
                    span.setAttribute("kafka.partition." + i, metadata.partition());
                    span.setAttribute("kafka.offset." + i, metadata.offset());

                    metrics.counter("mqbridge_messages_published_total",
                            "topic", metadata.topic(),
                            "route_id", sentDecisions.get(i).routeId()
                    ).increment();

                    LOG.debugf("Published to Kafka: topic=%s, partition=%d, offset=%d",
                            metadata.topic(), metadata.partition(), metadata.offset());

                } catch (Exception e) {
                    LOG.errorf(e, "Kafka publish failed for route: %s", sentDecisions.get(i).routeId());
                    allSuccess = false;
                    break;
                }
            }

            if (allSuccess) {
                if (useTransaction) {
                    kafkaPool.get(decisions.get(0).kafkaConnectionRef()).commitTransaction();
                }
                // Record dedup key on success
                if (config.idempotency() != null && config.idempotency().enabled() && dedupStore != null) {
                    String dedupKey = DedupKeyExtractor.extract(mqMessage, config.idempotency());
                    if (dedupKey != null) {
                        dedupStore.record(dedupKey);
                    }
                }
                session.commit();
            } else {
                if (useTransaction) {
                    kafkaPool.get(decisions.get(0).kafkaConnectionRef()).abortTransaction();
                }
                session.rollback();
                metrics.counter("mqbridge_retry_attempts_total",
                        "queue", config.queue(),
                        "route_id", decisions.get(0).routeId()
                ).increment();
            }

        } catch (Exception e) {
            if (useTransaction) {
                try {
                    kafkaPool.get(decisions.get(0).kafkaConnectionRef()).abortTransaction();
                } catch (Exception ex) {
                    LOG.warn("Failed to abort Kafka transaction", ex);
                }
            }
            throw e instanceof JMSException jmsEx ? jmsEx : new JMSException(e.getMessage());
        }
    }

    private void handleNoRoute(Message mqMessage) throws JMSException {
        String action = config.routing() != null ? config.routing().defaultAction() : "DLQ";
        switch (action) {
            case "DLQ" -> {
                dlqManager.send(mqMessage, "NO_ROUTE_MATCHED",
                        "No routing rules matched", config);
                session.commit();
            }
            case "DROP" -> {
                LOG.debugf("Dropping unroutable message: %s", mqMessage.getJMSMessageID());
                session.commit();
            }
            default -> {
                session.rollback();
            }
        }
    }

    private void handleProcessingError(Message mqMessage, Exception error) {
        try {
            LOG.errorf(error, "Processing error on subscription %s", config.id());
            dlqManager.send(mqMessage, "PROCESSING_ERROR", error.getMessage(), error, config);
            session.commit();
        } catch (JMSException e) {
            LOG.error("Failed to handle processing error, rolling back", e);
            try { session.rollback(); } catch (JMSException ex) { /* already in error */ }
        }
    }

    private int getRedeliveryCount(Message message) {
        try {
            return message.getIntProperty("JMSXDeliveryCount");
        } catch (Exception e) {
            return 0;
        }
    }

    private void sleepBeforeReconnect() {
        long delay = config.errorHandling() != null && config.errorHandling().retryPolicy() != null
                ? config.errorHandling().retryPolicy().backoff().initialDelayMs()
                : 5000;
        try {
            Thread.sleep(delay);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private void closeQuietly() {
        try { if (consumer != null) consumer.close(); } catch (Exception e) { /* ignore */ }
        try { if (session != null) session.close(); } catch (Exception e) { /* ignore */ }
        try { if (connection != null) connection.close(); } catch (Exception e) { /* ignore */ }
        consumer = null;
        session = null;
        connection = null;
    }

    public void stop() {
        this.running = false;
    }

    public boolean isRunning() {
        return running;
    }

    public SubscriptionConfig getConfig() {
        return config;
    }
}
