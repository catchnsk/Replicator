package com.corp.mqbridge.consumer;

import com.corp.mqbridge.config.model.BridgeConfig;
import com.corp.mqbridge.config.model.MqConnectionConfig;
import com.ibm.mq.jms.MQConnectionFactory;
import com.ibm.msg.client.wmq.WMQConstants;
import io.micrometer.core.instrument.MeterRegistry;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import jakarta.jms.Connection;
import jakarta.jms.JMSException;
import org.jboss.logging.Logger;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Factory for creating IBM MQ JMS connections.
 * Maintains a pool of connection factories keyed by connection ID.
 */
@ApplicationScoped
public class MqConnectionFactoryService {

    private static final Logger LOG = Logger.getLogger(MqConnectionFactoryService.class);

    private final Map<String, MQConnectionFactory> factories = new ConcurrentHashMap<>();
    private final MeterRegistry meterRegistry;

    @Inject
    public MqConnectionFactoryService(MeterRegistry meterRegistry) {
        this.meterRegistry = meterRegistry;
    }

    /**
     * Initialize connection factories from configuration.
     */
    public void initialize(BridgeConfig config) {
        for (MqConnectionConfig mqConfig : config.mqConnections()) {
            try {
                MQConnectionFactory factory = createFactory(mqConfig);
                factories.put(mqConfig.id(), factory);
                LOG.infof("MQ connection factory initialized: %s → %s:%d/%s",
                        mqConfig.id(), mqConfig.host(), mqConfig.port(), mqConfig.queueManager());
            } catch (JMSException e) {
                LOG.errorf(e, "Failed to create MQ connection factory for: %s", mqConfig.id());
                throw new RuntimeException("MQ connection factory init failed: " + mqConfig.id(), e);
            }
        }
    }

    /**
     * Create a new JMS Connection for the given connection ID.
     */
    public Connection createConnection(String connectionId) throws JMSException {
        MQConnectionFactory factory = factories.get(connectionId);
        if (factory == null) {
            throw new IllegalArgumentException("No MQ connection factory for ID: " + connectionId);
        }
        Connection connection = factory.createConnection();
        connection.start();
        meterRegistry.gauge("mqbridge_mq_connection_active",
                io.micrometer.core.instrument.Tags.of("connection_id", connectionId), 1);
        LOG.debugf("Created MQ connection for: %s", connectionId);
        return connection;
    }

    private MQConnectionFactory createFactory(MqConnectionConfig config) throws JMSException {
        MQConnectionFactory factory = new MQConnectionFactory();

        factory.setHostName(config.host());
        factory.setPort(config.port());
        factory.setChannel(config.channel());
        factory.setQueueManager(config.queueManager());
        factory.setTransportType(WMQConstants.WMQ_CM_CLIENT);

        // Connection name list for HA (host(port))
        factory.setConnectionNameList(config.host() + "(" + config.port() + ")");

        // Automatic reconnection
        factory.setClientReconnectOptions(WMQConstants.WMQ_CLIENT_RECONNECT);
        if (config.connectionPool() != null) {
            factory.setClientReconnectTimeout(
                    (int) (config.connectionPool().reconnectDelayMs() / 1000) *
                            Math.max(config.connectionPool().reconnectMaxAttempts(), 10));
        }

        // TLS configuration
        if (config.tls() != null && config.tls().enabled()) {
            factory.setSSLCipherSuite(config.tls().cipherSuite());
            if (config.tls().trustStorePath() != null) {
                System.setProperty("javax.net.ssl.trustStore", config.tls().trustStorePath());
            }
            if (config.tls().keyStorePath() != null) {
                System.setProperty("javax.net.ssl.keyStore", config.tls().keyStorePath());
            }
        }

        // Credentials (resolved from K8s secrets/env vars)
        if (config.credentials() != null) {
            String username = resolveSecret(config.credentials().usernameKey());
            String password = resolveSecret(config.credentials().passwordKey());
            if (username != null) {
                factory.setStringProperty(WMQConstants.USERID, username);
                factory.setStringProperty(WMQConstants.PASSWORD, password);
            }
        }

        return factory;
    }

    /**
     * Resolve a secret value from environment variable or system property.
     * In Kubernetes, secrets are typically mounted as env vars.
     */
    private String resolveSecret(String key) {
        if (key == null) return null;
        String value = System.getenv(key);
        if (value == null) {
            value = System.getProperty(key);
        }
        return value;
    }

    /**
     * Close all connection factories.
     */
    public void shutdown() {
        factories.clear();
        LOG.info("MQ connection factories shut down");
    }
}
