package com.corp.mqbridge.transform;

import jakarta.jms.Message;
import org.apache.kafka.clients.producer.ProducerRecord;

/**
 * Transforms a JMS Message into a Kafka ProducerRecord.
 */
public interface MessageTransformer {

    /**
     * Transform an MQ JMS message into a Kafka ProducerRecord.
     *
     * @param message the source JMS message
     * @return the Kafka ProducerRecord ready for publishing
     * @throws TransformException if transformation fails
     */
    ProducerRecord<byte[], byte[]> transform(Message message) throws TransformException;

    class TransformException extends RuntimeException {
        public TransformException(String message) { super(message); }
        public TransformException(String message, Throwable cause) { super(message, cause); }
    }
}
