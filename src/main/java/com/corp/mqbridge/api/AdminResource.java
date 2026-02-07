package com.corp.mqbridge.api;

import com.corp.mqbridge.config.ConfigService;
import com.corp.mqbridge.consumer.SubscriptionManager;
import jakarta.inject.Inject;
import jakarta.ws.rs.*;
import jakarta.ws.rs.core.MediaType;
import jakarta.ws.rs.core.Response;
import org.jboss.logging.Logger;

import java.time.Instant;
import java.util.Map;

/**
 * REST admin API for managing the MQ Bridge service.
 * Provides config management, subscription monitoring, and operational endpoints.
 */
@Path("/api/v1")
@Produces(MediaType.APPLICATION_JSON)
public class AdminResource {

    private static final Logger LOG = Logger.getLogger(AdminResource.class);

    @Inject
    ConfigService configService;

    @Inject
    SubscriptionManager subscriptionManager;

    // ── Configuration Endpoints ────────────────────────────────────

    /**
     * GET /api/v1/config — Return current running configuration.
     */
    @GET
    @Path("/config")
    public Response getConfig() {
        var config = configService.getConfig();
        if (config == null) {
            return Response.status(Response.Status.SERVICE_UNAVAILABLE)
                    .entity(Map.of("error", "Configuration not loaded"))
                    .build();
        }
        return Response.ok(config).build();
    }

    /**
     * POST /api/v1/config/reload — Trigger hot-reload of configuration.
     */
    @POST
    @Path("/config/reload")
    public Response reloadConfig() {
        LOG.info("Config reload requested via API");

        var result = configService.reload();
        if (result.success()) {
            return Response.ok(Map.of(
                    "result", "APPLIED",
                    "message", result.message(),
                    "reloadedAt", Instant.now().toString()
            )).build();
        } else {
            return Response.status(Response.Status.INTERNAL_SERVER_ERROR)
                    .entity(Map.of(
                            "result", "FAILED",
                            "message", result.message()
                    )).build();
        }
    }

    /**
     * POST /api/v1/config/validate — Validate a config without applying.
     */
    @POST
    @Path("/config/validate")
    @Consumes(MediaType.APPLICATION_JSON)
    public Response validateConfig(String yamlContent) {
        try {
            var result = configService.validate(yamlContent);
            if (result.valid()) {
                return Response.ok(Map.of("valid", true)).build();
            } else {
                return Response.status(422)
                        .entity(Map.of("valid", false, "errors", result.error()))
                        .build();
            }
        } catch (Exception e) {
            return Response.status(422)
                    .entity(Map.of("valid", false, "errors", e.getMessage()))
                    .build();
        }
    }

    // ── Subscription Endpoints ─────────────────────────────────────

    /**
     * GET /api/v1/subscriptions — List all active subscriptions and their status.
     */
    @GET
    @Path("/subscriptions")
    public Response listSubscriptions() {
        var status = subscriptionManager.getStatus();
        return Response.ok(status).build();
    }

    /**
     * GET /api/v1/subscriptions/{id}/stats — Get per-subscription metrics.
     */
    @GET
    @Path("/subscriptions/{id}/stats")
    public Response getSubscriptionStats(@PathParam("id") String subscriptionId) {
        var allStatus = subscriptionManager.getStatus();
        var status = allStatus.get(subscriptionId);

        if (status == null) {
            return Response.status(Response.Status.NOT_FOUND)
                    .entity(Map.of("error", "Subscription not found: " + subscriptionId))
                    .build();
        }

        return Response.ok(status).build();
    }

    // ── Info Endpoint ──────────────────────────────────────────────

    /**
     * GET /api/v1/info — Service information.
     */
    @GET
    @Path("/info")
    public Response getInfo() {
        var config = configService.getConfig();
        return Response.ok(Map.of(
                "service", "mq-kafka-bridge",
                "version", "1.0.0",
                "instanceId", config != null ? config.global().instanceId() : "unknown",
                "subscriptions", subscriptionManager.getStatus().size(),
                "timestamp", Instant.now().toString()
        )).build();
    }
}
