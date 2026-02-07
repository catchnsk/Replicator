package com.corp.mqbridge.dedup;

import com.corp.mqbridge.config.model.DedupKeyStrategyConfig;
import com.corp.mqbridge.config.model.IdempotencyConfig;
import com.jayway.jsonpath.JsonPath;
import jakarta.jms.JMSException;
import jakarta.jms.Message;
import jakarta.jms.TextMessage;
import org.jboss.logging.Logger;

/**
 * Extracts deduplication keys from JMS messages based on configuration.
 */
public final class DedupKeyExtractor {

    private static final Logger LOG = Logger.getLogger(DedupKeyExtractor.class);

    private DedupKeyExtractor() {}

    public static String extract(Message message, IdempotencyConfig config) {
        if (config == null || config.dedupKeyStrategy() == null) return null;
        try {
            return extractFromStrategy(message, config.dedupKeyStrategy());
        } catch (Exception e) {
            LOG.warnf(e, "Failed to extract dedup key");
            return null;
        }
    }

    private static String extractFromStrategy(Message message, DedupKeyStrategyConfig strategy)
            throws JMSException {
        return switch (strategy.type()) {
            case "mqmd_field" -> switch (strategy.value()) {
                case "MessageId" -> message.getJMSMessageID();
                case "CorrelationId" -> message.getJMSCorrelationID();
                default -> message.getStringProperty(strategy.value());
            };
            case "header" -> message.getStringProperty(strategy.value());
            case "body_jsonpath" -> {
                if (message instanceof TextMessage tm) {
                    String body = tm.getText();
                    if (body != null) {
                        Object result = JsonPath.read(body, strategy.value());
                        yield result != null ? result.toString() : null;
                    }
                }
                yield null;
            }
            case "composite" -> {
                if (strategy.components() == null) yield null;
                StringBuilder sb = new StringBuilder();
                for (int i = 0; i < strategy.components().size(); i++) {
                    if (i > 0) sb.append(strategy.separator());
                    String part = extractFromStrategy(message, strategy.components().get(i));
                    sb.append(part != null ? part : "");
                }
                yield sb.toString();
            }
            default -> null;
        };
    }
}
