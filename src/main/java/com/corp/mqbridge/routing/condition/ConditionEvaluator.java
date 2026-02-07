package com.corp.mqbridge.routing.condition;

import com.corp.mqbridge.config.model.ConditionConfig;
import com.jayway.jsonpath.JsonPath;
import com.jayway.jsonpath.PathNotFoundException;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.jms.JMSException;
import jakarta.jms.Message;
import jakarta.jms.TextMessage;
import org.jboss.logging.Logger;

import java.util.List;

/**
 * Evaluates routing conditions (always, header, body_jsonpath, composite)
 * against incoming JMS messages.
 */
@ApplicationScoped
public class ConditionEvaluator {

    private static final Logger LOG = Logger.getLogger(ConditionEvaluator.class);

    /**
     * Evaluate a condition against a JMS message.
     */
    public boolean evaluate(ConditionConfig condition, Message message) throws JMSException {
        if (condition == null) return true;

        return switch (condition.type()) {
            case "always" -> true;
            case "header" -> evaluateHeader(condition, message);
            case "body_jsonpath" -> evaluateJsonPath(condition, message);
            case "composite" -> evaluateComposite(condition, message);
            default -> {
                LOG.warnf("Unknown condition type: %s, defaulting to false", condition.type());
                yield false;
            }
        };
    }

    private boolean evaluateHeader(ConditionConfig condition, Message message) throws JMSException {
        String headerName = condition.headerName();
        String actualValue = message.getStringProperty(headerName);

        // Also check standard JMS headers
        if (actualValue == null) {
            actualValue = switch (headerName) {
                case "JMSCorrelationID" -> message.getJMSCorrelationID();
                case "JMSMessageID" -> message.getJMSMessageID();
                case "JMSType" -> message.getJMSType();
                case "JMSPriority" -> String.valueOf(message.getJMSPriority());
                case "JMSDeliveryMode" -> String.valueOf(message.getJMSDeliveryMode());
                case "JMSTimestamp" -> String.valueOf(message.getJMSTimestamp());
                default -> null;
            };
        }

        return compareValues(actualValue, condition.operator(), condition.value(), condition.values());
    }

    private boolean evaluateJsonPath(ConditionConfig condition, Message message) {
        try {
            if (!(message instanceof TextMessage textMessage)) {
                LOG.debug("Non-text message, JSONPath evaluation returns false");
                return false;
            }

            String body = textMessage.getText();
            if (body == null || body.isBlank()) return false;

            Object result;
            try {
                result = JsonPath.read(body, condition.expression());
            } catch (PathNotFoundException e) {
                return "exists".equals(condition.operator()) ? false : false;
            }

            if ("exists".equals(condition.operator())) {
                return result != null;
            }

            String actualValue = result != null ? result.toString() : null;
            return compareValues(actualValue, condition.operator(), condition.value(), condition.values());

        } catch (JMSException e) {
            LOG.warnf(e, "Error extracting message body for JSONPath evaluation");
            return false;
        }
    }

    private boolean evaluateComposite(ConditionConfig condition, Message message) throws JMSException {
        List<ConditionConfig> subConditions = condition.conditions();
        if (subConditions == null || subConditions.isEmpty()) return true;

        String operator = condition.operator();
        if ("AND".equalsIgnoreCase(operator)) {
            for (ConditionConfig sub : subConditions) {
                if (!evaluate(sub, message)) return false;
            }
            return true;
        } else if ("OR".equalsIgnoreCase(operator)) {
            for (ConditionConfig sub : subConditions) {
                if (evaluate(sub, message)) return true;
            }
            return false;
        } else if ("NOT".equalsIgnoreCase(operator)) {
            // NOT applies to first sub-condition only
            return !evaluate(subConditions.get(0), message);
        }

        LOG.warnf("Unknown composite operator: %s, defaulting to AND", operator);
        return subConditions.stream().allMatch(sub -> {
            try { return evaluate(sub, message); }
            catch (JMSException e) { return false; }
        });
    }

    /**
     * Compare values using the given operator.
     */
    private boolean compareValues(String actual, String operator, String expected, List<String> expectedValues) {
        if (actual == null && !"exists".equals(operator)) return false;
        if (operator == null) operator = "eq";

        return switch (operator.toLowerCase()) {
            case "eq" -> actual != null && actual.equals(expected);
            case "neq", "ne" -> actual == null || !actual.equals(expected);
            case "gt" -> compareNumeric(actual, expected) > 0;
            case "gte", "ge" -> compareNumeric(actual, expected) >= 0;
            case "lt" -> compareNumeric(actual, expected) < 0;
            case "lte", "le" -> compareNumeric(actual, expected) <= 0;
            case "contains" -> actual != null && actual.contains(expected);
            case "starts_with" -> actual != null && actual.startsWith(expected);
            case "ends_with" -> actual != null && actual.endsWith(expected);
            case "regex" -> actual != null && actual.matches(expected);
            case "in" -> expectedValues != null && expectedValues.contains(actual);
            case "not_in" -> expectedValues == null || !expectedValues.contains(actual);
            case "exists" -> actual != null;
            case "not_exists" -> actual == null;
            default -> {
                LOG.warnf("Unknown operator: %s", operator);
                yield false;
            }
        };
    }

    private int compareNumeric(String actual, String expected) {
        try {
            double a = Double.parseDouble(actual);
            double e = Double.parseDouble(expected);
            return Double.compare(a, e);
        } catch (NumberFormatException ex) {
            return actual.compareTo(expected);
        }
    }
}
