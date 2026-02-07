package com.corp.mqbridge.transform;

import com.corp.mqbridge.config.model.PartitionKeyConfig;
import com.jayway.jsonpath.JsonPath;
import jakarta.jms.JMSException;
import jakarta.jms.Message;
import jakarta.jms.TextMessage;
import org.jboss.logging.Logger;

import java.nio.charset.StandardCharsets;

/**
 * Extracts partition keys from JMS messages based on the configured strategy.
 */
public final class PartitionKeyExtractor {

    private static final Logger LOG = Logger.getLogger(PartitionKeyExtractor.class);

    private PartitionKeyExtractor() {}

    /**
     * Extract the partition key as bytes.
     */
    public static byte[] extract(Message message, PartitionKeyConfig config) {
        if (config == null) return null;

        try {
            String key = extractString(message, config);
            return key != null ? key.getBytes(StandardCharsets.UTF_8) : null;
        } catch (Exception e) {
            LOG.warnf(e, "Failed to extract partition key using strategy: %s", config.type());
            return null;
        }
    }

    private static String extractString(Message message, PartitionKeyConfig config) throws JMSException {
        return switch (config.type()) {
            case "header" -> {
                String val = message.getStringProperty(config.value());
                if (val == null) {
                    // Check standard JMS headers
                    val = switch (config.value()) {
                        case "JMSCorrelationID" -> message.getJMSCorrelationID();
                        case "JMSMessageID" -> message.getJMSMessageID();
                        case "JMSType" -> message.getJMSType();
                        default -> null;
                    };
                }
                yield val;
            }
            case "body_jsonpath" -> {
                if (message instanceof TextMessage tm) {
                    String body = tm.getText();
                    if (body != null) {
                        Object result = JsonPath.read(body, config.value());
                        yield result != null ? result.toString() : null;
                    }
                }
                yield null;
            }
            case "mqmd_field" -> {
                yield switch (config.value()) {
                    case "MessageId" -> message.getJMSMessageID();
                    case "CorrelationId" -> message.getJMSCorrelationID();
                    case "Priority" -> String.valueOf(message.getJMSPriority());
                    default -> message.getStringProperty(config.value());
                };
            }
            case "static" -> config.value();
            case "composite" -> {
                if (config.components() == null) yield null;
                StringBuilder sb = new StringBuilder();
                for (int i = 0; i < config.components().size(); i++) {
                    if (i > 0) sb.append(config.separator());
                    String part = extractString(message, config.components().get(i));
                    sb.append(part != null ? part : "");
                }
                yield sb.toString();
            }
            default -> null;
        };
    }
}
