package com.corp.mqbridge.producer;

import com.corp.mqbridge.config.model.BridgeConfig;
import com.corp.mqbridge.config.model.KafkaConnectionConfig;
import com.corp.mqbridge.config.model.KafkaProducerConfig;
import io.micrometer.core.instrument.MeterRegistry;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.jboss.logging.Logger;

import java.util.Map;
import java.util.Properties;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Manages a pool of thread-safe KafkaProducer instances.
 * One producer per distinct Kafka connection configuration.
 */
@ApplicationScoped
public class KafkaProducerPool {

    private static final Logger LOG = Logger.getLogger(KafkaProducerPool.class);

    private final Map<String, KafkaProducer<byte[], byte[]>> producers = new ConcurrentHashMap<>();
    private final MeterRegistry meterRegistry;

    @Inject
    public KafkaProducerPool(MeterRegistry meterRegistry) {
        this.meterRegistry = meterRegistry;
    }

    /**
     * Initialize producers from configuration.
     */
    public void initialize(BridgeConfig config) {
        for (KafkaConnectionConfig kafkaConfig : config.kafkaConnections()) {
            try {
                KafkaProducer<byte[], byte[]> producer = createProducer(kafkaConfig, config.global().instanceId());
                producers.put(kafkaConfig.id(), producer);
                LOG.infof("Kafka producer initialized: %s → %s",
                        kafkaConfig.id(), kafkaConfig.bootstrapServers());
            } catch (Exception e) {
                LOG.errorf(e, "Failed to create Kafka producer for: %s", kafkaConfig.id());
                throw new RuntimeException("Kafka producer init failed: " + kafkaConfig.id(), e);
            }
        }
    }

    /**
     * Get a producer by connection ID.
     */
    public KafkaProducer<byte[], byte[]> get(String connectionId) {
        KafkaProducer<byte[], byte[]> producer = producers.get(connectionId);
        if (producer == null) {
            throw new IllegalArgumentException("No Kafka producer for connection ID: " + connectionId);
        }
        return producer;
    }

    /**
     * Initialize Kafka transactions for a specific connection (required for exactly-once).
     */
    public void initTransactions(String connectionId) {
        KafkaProducer<byte[], byte[]> producer = get(connectionId);
        producer.initTransactions();
        LOG.infof("Kafka transactions initialized for: %s", connectionId);
    }

    private KafkaProducer<byte[], byte[]> createProducer(KafkaConnectionConfig config, String instanceId) {
        Properties props = new Properties();

        // Bootstrap servers
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, config.bootstrapServers());

        // Serializers
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());

        // Producer reliability settings
        KafkaProducerConfig producerCfg = config.producer();
        if (producerCfg != null) {
            props.put(ProducerConfig.ACKS_CONFIG, producerCfg.acks());
            props.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, producerCfg.idempotent());
            props.put(ProducerConfig.MAX_IN_FLIGHT_REQUESTS_PER_CONNECTION,
                    producerCfg.maxInFlightPerConnection());
            props.put(ProducerConfig.BATCH_SIZE_CONFIG, producerCfg.batchSizeBytes());
            props.put(ProducerConfig.LINGER_MS_CONFIG, producerCfg.lingerMs());
            props.put(ProducerConfig.COMPRESSION_TYPE_CONFIG, producerCfg.compressionType());
            props.put(ProducerConfig.RETRIES_CONFIG, producerCfg.retries());
            props.put(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, (int) producerCfg.deliveryTimeoutMs());
            props.put(ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, 30000);

            // Transactional ID for exactly-once
            if (producerCfg.transactionalId() != null) {
                String txnId = producerCfg.transactionalId()
                        .replace("${instanceId}", instanceId);
                props.put(ProducerConfig.TRANSACTIONAL_ID_CONFIG, txnId);
            }
        }

        // TLS configuration
        if (config.tls() != null && config.tls().enabled()) {
            props.put("security.protocol", "SSL");
            if (config.tls().trustStorePath() != null) {
                props.put("ssl.truststore.location", config.tls().trustStorePath());
                props.put("ssl.truststore.type", "PEM");
            }
            if (config.tls().keyStorePath() != null) {
                props.put("ssl.keystore.location", config.tls().keyStorePath());
                props.put("ssl.keystore.type", "PEM");
            }
        }

        // SASL credentials
        if (config.credentials() != null && config.credentials().mechanism() != null) {
            String protocol = (config.tls() != null && config.tls().enabled())
                    ? config.credentials().mechanism() : "SASL_PLAINTEXT";
            props.put("security.protocol", protocol);
            props.put("sasl.mechanism", config.credentials().saslMechanism());

            String username = resolveSecret(config.credentials().usernameKey());
            String password = resolveSecret(config.credentials().passwordKey());
            if (username != null && password != null) {
                props.put("sasl.jaas.config",
                        "org.apache.kafka.common.security.scram.ScramLoginModule required " +
                                "username=\"" + username + "\" password=\"" + password + "\";");
            }
        }

        // Client ID
        props.put(ProducerConfig.CLIENT_ID_CONFIG, "mqbridge-" + instanceId + "-" + config.id());

        return new KafkaProducer<>(props);
    }

    private String resolveSecret(String key) {
        if (key == null) return null;
        String value = System.getenv(key);
        if (value == null) value = System.getProperty(key);
        return value;
    }

    /**
     * Close all producers gracefully.
     */
    public void shutdown() {
        producers.forEach((id, producer) -> {
            try {
                LOG.infof("Closing Kafka producer: %s", id);
                producer.flush();
                producer.close();
            } catch (Exception e) {
                LOG.warnf(e, "Error closing Kafka producer: %s", id);
            }
        });
        producers.clear();
        LOG.info("All Kafka producers shut down");
    }
}
