package com.corp.mqbridge.transform;

import com.corp.mqbridge.routing.RoutingDecision;
import jakarta.jms.BytesMessage;
import jakarta.jms.JMSException;
import jakarta.jms.Message;
import jakarta.jms.TextMessage;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.header.internals.RecordHeaders;

import java.nio.charset.StandardCharsets;
import java.util.Enumeration;

/**
 * Passthrough transformer — forwards the raw MQ message body to Kafka
 * without modification. MQMD and JMS headers are mapped to Kafka headers.
 */
public class PassthroughTransformer implements MessageTransformer {

    private final RoutingDecision decision;

    public PassthroughTransformer(RoutingDecision decision) {
        this.decision = decision;
    }

    @Override
    public ProducerRecord<byte[], byte[]> transform(Message message) throws TransformException {
        try {
            byte[] key = PartitionKeyExtractor.extract(message, decision.partitionKeyStrategy());
            byte[] value = extractBody(message);
            RecordHeaders headers = mapHeaders(message);

            return new ProducerRecord<>(
                    decision.topic(),
                    null, // partition (let Kafka decide based on key)
                    message.getJMSTimestamp(),
                    key,
                    value,
                    headers
            );
        } catch (JMSException e) {
            throw new TransformException("Failed to transform message in passthrough mode", e);
        }
    }

    private byte[] extractBody(Message message) throws JMSException {
        if (message instanceof TextMessage textMsg) {
            String text = textMsg.getText();
            return text != null ? text.getBytes(StandardCharsets.UTF_8) : new byte[0];
        } else if (message instanceof BytesMessage bytesMsg) {
            byte[] data = new byte[(int) bytesMsg.getBodyLength()];
            bytesMsg.readBytes(data);
            return data;
        } else {
            // Fallback: try to get body as string
            String body = message.getBody(String.class);
            return body != null ? body.getBytes(StandardCharsets.UTF_8) : new byte[0];
        }
    }

    private RecordHeaders mapHeaders(Message message) throws JMSException {
        RecordHeaders headers = new RecordHeaders();

        // Map standard MQMD/JMS headers
        addHeader(headers, "x-mq-message-id", message.getJMSMessageID());
        addHeader(headers, "x-correlation-id", message.getJMSCorrelationID());
        addHeader(headers, "x-mq-timestamp", String.valueOf(message.getJMSTimestamp()));
        addHeader(headers, "x-mq-priority", String.valueOf(message.getJMSPriority()));
        addHeader(headers, "x-mq-delivery-mode", String.valueOf(message.getJMSDeliveryMode()));

        if (message.getJMSType() != null) {
            addHeader(headers, "x-mq-type", message.getJMSType());
        }
        if (message.getJMSReplyTo() != null) {
            addHeader(headers, "x-mq-reply-to", message.getJMSReplyTo().toString());
        }

        // Map all user-defined JMS properties
        Enumeration<?> propertyNames = message.getPropertyNames();
        while (propertyNames.hasMoreElements()) {
            String name = (String) propertyNames.nextElement();
            String value = message.getStringProperty(name);
            if (value != null) {
                addHeader(headers, "x-jms-" + name, value);
            }
        }

        return headers;
    }

    private void addHeader(RecordHeaders headers, String key, String value) {
        if (value != null) {
            headers.add(key, value.getBytes(StandardCharsets.UTF_8));
        }
    }
}
