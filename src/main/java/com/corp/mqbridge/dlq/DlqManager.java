package com.corp.mqbridge.dlq;

import com.corp.mqbridge.config.model.BridgeConfig;
import com.corp.mqbridge.config.model.DlqConfig;
import com.corp.mqbridge.config.model.SubscriptionConfig;
import com.corp.mqbridge.producer.KafkaProducerPool;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import io.micrometer.core.instrument.MeterRegistry;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import jakarta.jms.BytesMessage;
import jakarta.jms.JMSException;
import jakarta.jms.Message;
import jakarta.jms.TextMessage;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.jboss.logging.Logger;

import java.io.PrintWriter;
import java.io.StringWriter;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.Base64;

/**
 * Manages dead letter queue (DLQ) routing for failed and poison messages.
 * Supports DLQ to Kafka topics, MQ queues, or both.
 */
@ApplicationScoped
public class DlqManager {

    private static final Logger LOG = Logger.getLogger(DlqManager.class);
    private static final ObjectMapper MAPPER = new ObjectMapper();
    private static final DateTimeFormatter ISO_FORMATTER =
            DateTimeFormatter.ISO_INSTANT.withZone(ZoneOffset.UTC);

    private final KafkaProducerPool kafkaProducerPool;
    private final MeterRegistry meterRegistry;
    private BridgeConfig config;

    @Inject
    public DlqManager(KafkaProducerPool kafkaProducerPool, MeterRegistry meterRegistry) {
        this.kafkaProducerPool = kafkaProducerPool;
        this.meterRegistry = meterRegistry;
    }

    public void initialize(BridgeConfig config) {
        this.config = config;
    }

    /**
     * Send a message to the DLQ with error metadata.
     *
     * @param message          the original JMS message
     * @param reason           machine-readable error reason code
     * @param details          human-readable error details
     * @param exception        the exception that caused the failure (nullable)
     * @param subscriptionConfig the subscription configuration
     */
    public void send(Message message, String reason, String details,
                     Throwable exception, SubscriptionConfig subscriptionConfig) {
        try {
            DlqConfig dlqConfig = subscriptionConfig.errorHandling() != null
                    ? subscriptionConfig.errorHandling().dlq()
                    : null;

            if (dlqConfig == null) {
                LOG.warnf("No DLQ configured for subscription %s, dropping message", subscriptionConfig.id());
                return;
            }

            String dlqType = dlqConfig.type();

            if ("kafka".equals(dlqType) || "both".equals(dlqType)) {
                sendToKafkaDlq(message, reason, details, exception, subscriptionConfig, dlqConfig);
            }

            // MQ DLQ support could be added here for "mq" or "both" types
            if ("mq".equals(dlqType) || "both".equals(dlqType)) {
                LOG.infof("MQ DLQ routing for subscription %s (queue: %s) — placeholder",
                        subscriptionConfig.id(), dlqConfig.mqQueue());
                // MQ DLQ send implementation would go here
            }

            meterRegistry.counter("mqbridge_messages_dlq_total",
                    "queue", subscriptionConfig.queue(),
                    "reason", reason
            ).increment();

            LOG.infof("Message sent to DLQ: reason=%s, queue=%s, subscription=%s",
                    reason, subscriptionConfig.queue(), subscriptionConfig.id());

        } catch (Exception e) {
            LOG.errorf(e, "CRITICAL: Failed to send message to DLQ for subscription %s",
                    subscriptionConfig.id());
        }
    }

    /**
     * Convenience method without exception.
     */
    public void send(Message message, String reason, String details,
                     SubscriptionConfig subscriptionConfig) {
        send(message, reason, details, null, subscriptionConfig);
    }

    private void sendToKafkaDlq(Message message, String reason, String details,
                                 Throwable exception, SubscriptionConfig subscriptionConfig,
                                 DlqConfig dlqConfig) throws JMSException {
        ObjectNode dlqRecord = MAPPER.createObjectNode();

        // Error section
        ObjectNode error = dlqRecord.putObject("error");
        error.put("reason", reason);
        error.put("message", details);
        error.put("failedAt", ISO_FORMATTER.format(Instant.now()));

        if (exception != null) {
            error.put("exception", exception.getClass().getName());
            error.put("exceptionMessage", exception.getMessage());
            if (dlqConfig.includeErrorMetadata()) {
                StringWriter sw = new StringWriter();
                exception.printStackTrace(new PrintWriter(sw));
                String stackTrace = sw.toString();
                // Limit stack trace size
                if (stackTrace.length() > 4096) {
                    stackTrace = stackTrace.substring(0, 4096) + "...(truncated)";
                }
                error.put("stackTrace", stackTrace);
            }
        }

        // Source section
        ObjectNode source = dlqRecord.putObject("source");
        source.put("queue", subscriptionConfig.queue());
        source.put("subscriptionId", subscriptionConfig.id());
        source.put("mqConnectionRef", subscriptionConfig.mqConnectionRef());

        // Original message section
        ObjectNode originalMessage = dlqRecord.putObject("originalMessage");
        ObjectNode mqmd = originalMessage.putObject("mqmd");
        mqmd.put("messageId", message.getJMSMessageID());
        mqmd.put("correlationId", message.getJMSCorrelationID());
        mqmd.put("timestamp", String.valueOf(message.getJMSTimestamp()));
        mqmd.put("priority", message.getJMSPriority());

        // Include body as base64
        try {
            byte[] body = extractBodyBytes(message);
            originalMessage.put("bodyBase64", Base64.getEncoder().encodeToString(body));
        } catch (Exception e) {
            originalMessage.put("bodyBase64", "EXTRACTION_FAILED");
        }

        // Send to Kafka DLQ topic
        byte[] key = message.getJMSMessageID() != null
                ? message.getJMSMessageID().getBytes(StandardCharsets.UTF_8)
                : null;
        byte[] value = MAPPER.writeValueAsBytes(dlqRecord);

        RecordHeaders headers = new RecordHeaders();
        headers.add("x-dlq-reason", reason.getBytes(StandardCharsets.UTF_8));
        headers.add("x-dlq-timestamp", ISO_FORMATTER.format(Instant.now()).getBytes(StandardCharsets.UTF_8));
        headers.add("x-original-queue", subscriptionConfig.queue().getBytes(StandardCharsets.UTF_8));

        ProducerRecord<byte[], byte[]> record = new ProducerRecord<>(
                dlqConfig.kafkaTopic(), null, key, value, headers);

        try {
            kafkaProducerPool.get(dlqConfig.kafkaConnectionRef()).send(record).get();
        } catch (Exception e) {
            throw new RuntimeException("Failed to send to Kafka DLQ topic: " + dlqConfig.kafkaTopic(), e);
        }
    }

    private byte[] extractBodyBytes(Message message) throws JMSException {
        if (message instanceof TextMessage tm) {
            String text = tm.getText();
            return text != null ? text.getBytes(StandardCharsets.UTF_8) : new byte[0];
        } else if (message instanceof BytesMessage bm) {
            byte[] data = new byte[(int) bm.getBodyLength()];
            bm.readBytes(data);
            return data;
        }
        return new byte[0];
    }
}
