# MQ Kafka Bridge

Enterprise-grade IBM MQ to Apache Kafka message replicator service. Consumes messages from IBM MQ queues and publishes them to Kafka topics with dynamic routing, transformation, and delivery guarantees.

## Architecture

```
IBM MQ Queue(s) → MQ Bridge → Apache Kafka Topic(s)
```

**Key components:** MQ Consumer Pool (virtual threads), Router (condition-based), Transformer (passthrough/JSON wrap), Kafka Producer Pool (thread-safe), DLQ Manager, Config Service (hot-reload).

## Tech Stack

| Component | Technology |
|---|---|
| Runtime | Java 21 + Quarkus 3.15 |
| Concurrency | Virtual threads (Project Loom) |
| MQ Client | IBM MQ JMS (`com.ibm.mq.allclient` 9.4.1) |
| Kafka Client | Apache Kafka clients 3.7.0 |
| Metrics | Micrometer + Prometheus |
| Tracing | OpenTelemetry (OTLP) |
| Health | SmallRye Health |
| Container | Eclipse Temurin 21, ZGC |

## Quick Start

### Prerequisites

- Java 21+
- Maven 3.9+
- Docker (for containerized deployment)
- Access to IBM MQ queue manager
- Access to Apache Kafka cluster

### Local Development

```bash
# Clone the repo
git clone https://github.com/your-org/mq-kafka-bridge.git
cd mq-kafka-bridge

# Edit config for your environment
cp src/main/resources/mqbridge-config.yaml src/main/resources/mqbridge-config-local.yaml
# Edit mqbridge-config-local.yaml with your MQ/Kafka details

# Run in dev mode
./mvnw quarkus:dev -Dmqbridge.config.path=src/main/resources/mqbridge-config-local.yaml
```

### Build

```bash
# JVM build
./mvnw package -DskipTests

# Docker build
docker build -t corp/mq-kafka-bridge:1.0.0 .
```

### Run Locally (Docker)

```bash
docker run -d \
  --name mq-bridge \
  -p 8080:8080 \
  -v $(pwd)/config:/config \
  -e MQ_USER=admin \
  -e MQ_PASSWORD=secret \
  -e KAFKA_USER=admin \
  -e KAFKA_PASSWORD=secret \
  corp/mq-kafka-bridge:1.0.0
```

## Deploy to Kubernetes

```bash
# Create namespace and resources
kubectl apply -f k8s/namespace.yaml
kubectl apply -f k8s/secret.yaml        # ← Update with real credentials first
kubectl apply -f k8s/configmap.yaml      # ← Update with your MQ/Kafka config
kubectl apply -f k8s/deployment.yaml
kubectl apply -f k8s/service.yaml
kubectl apply -f k8s/hpa.yaml
kubectl apply -f k8s/servicemonitor.yaml  # If using Prometheus Operator
```

### Verify

```bash
# Check pods
kubectl -n mq-bridge get pods

# Check logs
kubectl -n mq-bridge logs -l app.kubernetes.io/name=mq-kafka-bridge -f

# Check health
kubectl -n mq-bridge port-forward svc/mq-kafka-bridge 8080:8080
curl http://localhost:8080/health/ready
```

## Configuration

Configuration is managed via a YAML file mounted at `/config/mqbridge-config.yaml`. See `src/main/resources/mqbridge-config.yaml` for the full schema with comments.

### Key Concepts

- **MQ Connections** — Define IBM MQ queue manager connections with TLS and credentials
- **Kafka Connections** — Define Kafka cluster connections with SASL/TLS and producer settings
- **Subscriptions** — Bind an MQ queue to routing rules, transformations, and error handling
- **Routing Rules** — Condition-based message routing (always, header, body_jsonpath, composite)
- **Transform** — Passthrough (raw bytes) or JSON wrap (structured envelope with MQMD/headers/body)
- **Delivery** — At-least-once (default) or exactly-once via Kafka transactions

### Hot Reload

Configuration can be reloaded without restart:

```bash
curl -X POST http://localhost:8080/api/v1/config/reload
```

## API Endpoints

| Method | Path | Description |
|---|---|---|
| `GET` | `/health/live` | Liveness probe |
| `GET` | `/health/ready` | Readiness probe (MQ + Kafka) |
| `GET` | `/api/v1/config` | Current running config |
| `POST` | `/api/v1/config/reload` | Hot-reload configuration |
| `POST` | `/api/v1/config/validate` | Validate config without applying |
| `GET` | `/api/v1/subscriptions` | List active subscriptions |
| `GET` | `/api/v1/subscriptions/{id}/stats` | Per-subscription metrics |
| `GET` | `/api/v1/info` | Service information |
| `GET` | `/q/metrics` | Prometheus metrics |

## Delivery Guarantees

### At-Least-Once (Default)

1. MQ local transaction BEGIN
2. Kafka send with `acks=all` + idempotent producer
3. On Kafka ack → MQ commit (message removed)
4. On Kafka failure → MQ rollback (message redelivered)

### Exactly-Once (Kafka Transactions)

1. MQ local transaction BEGIN
2. Kafka `beginTransaction()`
3. Send records within transaction
4. Kafka `commitTransaction()` (atomic)
5. MQ commit

## Observability

### Metrics (Prometheus)

Key metrics exposed at `/q/metrics`:

- `mqbridge_messages_consumed_total` — Messages consumed from MQ
- `mqbridge_messages_published_total` — Messages published to Kafka
- `mqbridge_messages_dlq_total` — Messages sent to DLQ
- `mqbridge_message_processing_duration_seconds` — End-to-end latency
- `mqbridge_dedup_hits_total` — Duplicate messages suppressed
- `mqbridge_config_reload_total` — Config reload events

### Tracing (OpenTelemetry)

Set the OTLP endpoint:

```bash
OTEL_EXPORTER_OTLP_ENDPOINT=http://otel-collector:4317
```

Spans: `mq.receive` → `route.evaluate` → `transform.apply` → `kafka.produce` → `mq.commit`

### Logging

JSON-structured logs with correlation IDs, message IDs, queue/topic names, and trace context.

## Project Structure

```
mq-kafka-bridge/
├── pom.xml                          # Maven build with Quarkus BOM
├── Dockerfile                       # Multi-stage container build
├── src/main/java/com/corp/mqbridge/
│   ├── config/                      # ConfigService, YAML model classes
│   │   └── model/                   # 20+ record types for config schema
│   ├── consumer/                    # MqListenerTask, SubscriptionManager
│   ├── routing/                     # Router, ConditionEvaluator
│   ├── transform/                   # Passthrough/JsonWrap transformers
│   ├── producer/                    # KafkaProducerPool, HeaderSetter
│   ├── dlq/                         # DlqManager
│   ├── dedup/                       # DedupStore, InMemory impl
│   ├── health/                      # MQ/Kafka readiness checks
│   ├── api/                         # Admin REST API
│   ├── metrics/                     # Custom Prometheus metrics
│   └── lifecycle/                   # Startup/shutdown orchestration
├── src/main/resources/
│   ├── application.properties       # Quarkus config
│   └── mqbridge-config.yaml         # Sample bridge config
└── k8s/                             # Kubernetes manifests
    ├── namespace.yaml
    ├── configmap.yaml
    ├── secret.yaml
    ├── deployment.yaml
    ├── service.yaml
    ├── hpa.yaml
    └── servicemonitor.yaml
```

## License

Proprietary — Internal use only.
