package com.corp.mqbridge.routing;

import com.corp.mqbridge.config.model.ConditionConfig;
import com.corp.mqbridge.config.model.RoutingConfig;
import com.corp.mqbridge.config.model.RoutingRule;
import com.corp.mqbridge.config.model.TargetConfig;
import com.corp.mqbridge.routing.condition.ConditionEvaluator;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import jakarta.jms.JMSException;
import jakarta.jms.Message;
import org.jboss.logging.Logger;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

/**
 * Evaluates routing rules against incoming MQ messages.
 * Supports first-match and multi-match (fan-out) modes.
 */
@ApplicationScoped
public class Router {

    private static final Logger LOG = Logger.getLogger(Router.class);

    private final ConditionEvaluator conditionEvaluator;

    @Inject
    public Router(ConditionEvaluator conditionEvaluator) {
        this.conditionEvaluator = conditionEvaluator;
    }

    /**
     * Evaluate all routing rules against the given message.
     *
     * @param message  the incoming JMS message
     * @param routing  the routing configuration for this subscription
     * @return list of routing decisions (empty if no rules matched)
     */
    public List<RoutingDecision> evaluate(Message message, RoutingConfig routing) {
        if (routing == null || routing.rules() == null || routing.rules().isEmpty()) {
            return Collections.emptyList();
        }

        List<RoutingDecision> decisions = new ArrayList<>();

        for (RoutingRule rule : routing.rules()) {
            try {
                boolean matched = conditionEvaluator.evaluate(rule.condition(), message);

                if (matched) {
                    String reason = describeCondition(rule.condition());
                    for (TargetConfig target : rule.targets()) {
                        decisions.add(RoutingDecision.from(rule.id(), target, reason));
                    }

                    LOG.debugf("Route matched: %s → %s",
                            rule.id(),
                            rule.targets().stream().map(TargetConfig::topic).toList());

                    // In first-match mode, stop after the first match
                    if (!routing.multiMatch()) {
                        break;
                    }
                }
            } catch (Exception e) {
                LOG.warnf(e, "Error evaluating routing rule: %s", rule.id());
                // Skip this rule on error, continue evaluating remaining rules
            }
        }

        return decisions;
    }

    /**
     * Inspect: evaluate and return decisions without actually routing (for API).
     */
    public List<RouteInspection> inspect(Message message, RoutingConfig routing) {
        if (routing == null || routing.rules() == null) return Collections.emptyList();

        List<RouteInspection> inspections = new ArrayList<>();
        for (RoutingRule rule : routing.rules()) {
            try {
                boolean matched = conditionEvaluator.evaluate(rule.condition(), message);
                String reason = describeCondition(rule.condition());
                for (TargetConfig target : rule.targets()) {
                    inspections.add(new RouteInspection(
                            rule.id(), target.topic(), matched, reason
                    ));
                }
            } catch (Exception e) {
                for (TargetConfig target : rule.targets()) {
                    inspections.add(new RouteInspection(
                            rule.id(), target.topic(), false, "Error: " + e.getMessage()
                    ));
                }
            }
        }
        return inspections;
    }

    private String describeCondition(ConditionConfig condition) {
        return switch (condition.type()) {
            case "always" -> "condition type=always";
            case "header" -> String.format("header %s %s %s",
                    condition.headerName(), condition.operator(), condition.value());
            case "body_jsonpath" -> String.format("jsonpath %s %s %s",
                    condition.expression(), condition.operator(), condition.value());
            case "composite" -> String.format("composite(%s) with %d conditions",
                    condition.operator(), condition.conditions().size());
            default -> "unknown condition: " + condition.type();
        };
    }

    public record RouteInspection(String routeId, String topic, boolean matched, String reason) {}
}
