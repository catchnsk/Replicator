package com.corp.mqbridge.transform;

import com.corp.mqbridge.config.model.HeaderMappingConfig;
import com.corp.mqbridge.config.model.PiiRedactionConfig;
import com.corp.mqbridge.config.model.TransformConfig;
import com.corp.mqbridge.routing.RoutingDecision;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import jakarta.jms.BytesMessage;
import jakarta.jms.JMSException;
import jakarta.jms.Message;
import jakarta.jms.TextMessage;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.header.internals.RecordHeaders;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.Base64;
import java.util.Enumeration;
import java.util.HexFormat;
import java.util.List;

/**
 * JSON wrap transformer — wraps the MQ message in a structured JSON envelope
 * containing meta, MQMD headers, JMS properties, and the message body.
 */
public class JsonWrapTransformer implements MessageTransformer {

    private static final ObjectMapper MAPPER = new ObjectMapper();
    private static final DateTimeFormatter ISO_FORMATTER =
            DateTimeFormatter.ISO_INSTANT.withZone(ZoneOffset.UTC);

    private final TransformConfig config;
    private final RoutingDecision decision;

    public JsonWrapTransformer(TransformConfig config, RoutingDecision decision) {
        this.config = config;
        this.decision = decision;
    }

    @Override
    public ProducerRecord<byte[], byte[]> transform(Message message) throws TransformException {
        try {
            ObjectNode envelope = MAPPER.createObjectNode();

            // Meta section
            ObjectNode meta = envelope.putObject("meta");
            meta.put("source", "mq-bridge");
            meta.put("processedAt", ISO_FORMATTER.format(Instant.now()));

            if (config.jsonWrap() != null && config.jsonWrap().additionalFields() != null) {
                config.jsonWrap().additionalFields().forEach(meta::put);
            }

            // MQMD section
            if (config.jsonWrap() == null || config.jsonWrap().includeMQMD()) {
                ObjectNode mqmd = envelope.putObject("mqmd");
                mqmd.put("messageId", message.getJMSMessageID());
                mqmd.put("correlationId", message.getJMSCorrelationID());
                mqmd.put("putTimestamp", ISO_FORMATTER.format(
                        Instant.ofEpochMilli(message.getJMSTimestamp())));
                mqmd.put("priority", message.getJMSPriority());
                mqmd.put("deliveryMode", message.getJMSDeliveryMode());
                if (message.getJMSType() != null) mqmd.put("format", message.getJMSType());
                if (message.getJMSReplyTo() != null) {
                    mqmd.put("replyToQueue", message.getJMSReplyTo().toString());
                }
                // Try to get userId
                String userId = message.getStringProperty("JMSXUserID");
                if (userId != null) mqmd.put("userId", userId);
            }

            // JMS Headers section
            if (config.jsonWrap() == null || config.jsonWrap().includeHeaders()) {
                ObjectNode headers = envelope.putObject("headers");
                Enumeration<?> propertyNames = message.getPropertyNames();
                while (propertyNames.hasMoreElements()) {
                    String name = (String) propertyNames.nextElement();
                    String value = message.getStringProperty(name);
                    if (value != null) {
                        headers.put(name, value);
                    }
                }
            }

            // Body section
            addBody(envelope, message);

            // PII redaction
            if (config.piiRedaction() != null && config.piiRedaction().enabled()) {
                applyPiiRedaction(envelope, config.piiRedaction());
            }

            byte[] value = MAPPER.writeValueAsBytes(envelope);
            byte[] key = PartitionKeyExtractor.extract(message, decision.partitionKeyStrategy());

            // Build Kafka headers (mapped headers)
            RecordHeaders kafkaHeaders = buildKafkaHeaders(message);

            return new ProducerRecord<>(
                    decision.topic(),
                    null,
                    message.getJMSTimestamp(),
                    key,
                    value,
                    kafkaHeaders
            );

        } catch (JMSException e) {
            throw new TransformException("Failed to wrap message in JSON envelope", e);
        } catch (Exception e) {
            throw new TransformException("JSON serialization failed", e);
        }
    }

    private void addBody(ObjectNode envelope, Message message) throws JMSException {
        if (message instanceof TextMessage textMsg) {
            String text = textMsg.getText();
            if (text != null) {
                try {
                    // Try to parse as JSON
                    JsonNode bodyJson = MAPPER.readTree(text);
                    envelope.set("body", bodyJson);
                } catch (Exception e) {
                    // Not JSON, store as string
                    envelope.put("body", text);
                }
            }
        } else if (message instanceof BytesMessage bytesMsg) {
            byte[] data = new byte[(int) bytesMsg.getBodyLength()];
            bytesMsg.readBytes(data);

            String encoding = config.jsonWrap() != null ? config.jsonWrap().bodyEncoding() : "UTF-8";
            if ("BASE64".equalsIgnoreCase(encoding)) {
                envelope.put("body", Base64.getEncoder().encodeToString(data));
                envelope.with("meta").put("bodyEncoding", "BASE64");
            } else {
                String text = new String(data, StandardCharsets.UTF_8);
                try {
                    JsonNode bodyJson = MAPPER.readTree(text);
                    envelope.set("body", bodyJson);
                } catch (Exception e) {
                    envelope.put("body", text);
                }
            }
        }
    }

    private void applyPiiRedaction(ObjectNode envelope, PiiRedactionConfig piiConfig) {
        if (piiConfig.fields() == null) return;

        JsonNode body = envelope.get("body");
        if (body != null && body.isObject()) {
            for (String field : piiConfig.fields()) {
                redactField((ObjectNode) body, field, piiConfig.algorithm());
            }
        }
    }

    private void redactField(ObjectNode node, String fieldPath, String algorithm) {
        // Support simple dot-notation path
        String[] parts = fieldPath.split("\\.");
        ObjectNode current = node;
        for (int i = 0; i < parts.length - 1; i++) {
            JsonNode child = current.get(parts[i]);
            if (child != null && child.isObject()) {
                current = (ObjectNode) child;
            } else {
                return; // Path doesn't exist
            }
        }

        String leafField = parts[parts.length - 1];
        JsonNode leafValue = current.get(leafField);
        if (leafValue != null && leafValue.isTextual()) {
            String redacted = hashValue(leafValue.asText(), algorithm);
            current.put(leafField, redacted);
        }
    }

    private String hashValue(String value, String algorithm) {
        try {
            MessageDigest digest = MessageDigest.getInstance(algorithm.replace("SHA256", "SHA-256"));
            byte[] hash = digest.digest(value.getBytes(StandardCharsets.UTF_8));
            return HexFormat.of().formatHex(hash);
        } catch (Exception e) {
            return "***REDACTED***";
        }
    }

    private RecordHeaders buildKafkaHeaders(Message message) throws JMSException {
        RecordHeaders headers = new RecordHeaders();

        // Standard headers
        addHeader(headers, "x-mq-message-id", message.getJMSMessageID());
        addHeader(headers, "x-correlation-id", message.getJMSCorrelationID());
        addHeader(headers, "x-mq-timestamp", String.valueOf(message.getJMSTimestamp()));

        // Mapped headers from config
        if (config.headerMapping() != null) {
            for (HeaderMappingConfig mapping : config.headerMapping()) {
                String value = resolveHeaderValue(message, mapping.from());
                addHeader(headers, mapping.to(), value);
            }
        }

        return headers;
    }

    private String resolveHeaderValue(Message message, String headerName) throws JMSException {
        return switch (headerName) {
            case "JMSCorrelationID" -> message.getJMSCorrelationID();
            case "JMSMessageID" -> message.getJMSMessageID();
            case "JMSTimestamp" -> String.valueOf(message.getJMSTimestamp());
            case "JMSPriority" -> String.valueOf(message.getJMSPriority());
            case "JMSType" -> message.getJMSType();
            default -> message.getStringProperty(headerName);
        };
    }

    private void addHeader(RecordHeaders headers, String key, String value) {
        if (value != null) {
            headers.add(key, value.getBytes(StandardCharsets.UTF_8));
        }
    }
}
