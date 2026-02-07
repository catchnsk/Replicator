![img.png](img.png)# MQ → Kafka API Listener / Replicator — Design Specification

**Version:** 1.0  
**Status:** Production-Ready Design  
**Classification:** Internal — Architecture

---

## Table of Contents

1. [High-Level Architecture](#1-high-level-architecture)
2. [Configuration Model](#2-configuration-model)
3. [Message Model](#3-message-model)
4. [Delivery Semantics](#4-delivery-semantics)
5. [Failure Scenarios & Recovery](#5-failure-scenarios--recovery)
6. [Observability](#6-observability)
7. [Security & Compliance](#7-security--compliance)
8. [API Surface](#8-api-surface)
9. [Implementation Recommendation](#9-implementation-recommendation)
10. [Example Configs](#10-example-configs)

---

## 1. High-Level Architecture

### 1.1 Component Overview

The service is internally named **MQ Bridge** and consists of the following logical components:

| Component | Responsibility |
|---|---|
| **MQ Consumer Pool** | Maintains JMS connections per queue, manages sessions and message listeners with configurable concurrency. |
| **Router** | Evaluates routing rules against incoming message headers/body to determine target Kafka topic(s). |
| **Transformer** | Applies per-route transformations: pass-through, JSON wrapping, header mapping, field extraction, schema serialization. |
| **Kafka Producer Pool** | Maintains pooled `KafkaProducer` instances (one per distinct producer config), handles acks/retries. |
| **Config Service** | Loads, validates, watches, and hot-reloads YAML configuration. Publishes change events internally. |
| **DLQ Manager** | Routes poison messages and terminal failures to configured DLQ topics/queues with full diagnostic metadata. |
| **Metrics Collector** | Exposes Prometheus metrics, records throughput counters, latency histograms, error rates, and lag gauges. |
| **Structured Logger** | Emits JSON-structured logs with correlationId, messageId, queue, topic, and span context. |
| **Tracer** | Propagates and emits OpenTelemetry spans across the full consume → route → publish pipeline. |
| **Admin API** | REST endpoints for health, readiness, config reload, route inspection, and metrics. |

### 1.2 Data Flow Diagram

```mermaid
flowchart LR
    subgraph IBM_MQ["IBM MQ"]
        Q1["Queue: orders.inbound"]
        Q2["Queue: events.notifications"]
    end

    subgraph MQ_Bridge["MQ Bridge Service"]
        direction TB
        MC["MQ Consumer Pool"]
        RT["Router"]
        TF["Transformer"]
        KP["Kafka Producer Pool"]
        DLQ["DLQ Manager"]
        CFG["Config Service"]
        OBS["Observability\n(Metrics / Logs / Traces)"]
        API["Admin API"]

        MC -->|raw message| RT
        RT -->|routed envelope| TF
        TF -->|serialized record| KP
        RT -.->|poison / no-match| DLQ
        KP -.->|terminal failure| DLQ
        CFG -.->|config change events| MC
        CFG -.->|config change events| RT
        OBS -.->|instruments| MC
        OBS -.->|instruments| KP
    end

    subgraph Kafka["Apache Kafka"]
        T1["Topic: orders.raw"]
        T2["Topic: orders.enriched"]
        T3["Topic: notifications.all"]
        DLQT["Topic: mq-bridge.dlq"]
    end

    Q1 --> MC
    Q2 --> MC
    KP --> T1
    KP --> T2
    KP --> T3
    DLQ --> DLQT
```

### 1.3 Sequence Diagram — Main Processing Loop

```mermaid
sequenceDiagram
    participant MQ as IBM MQ Queue
    participant Consumer as MQ Consumer
    participant Router as Router
    participant Transformer as Transformer
    participant Producer as Kafka Producer
    participant Kafka as Kafka Broker
    participant DLQ as DLQ Manager

    Consumer->>MQ: receive(timeout) [in MQ local txn]
    MQ-->>Consumer: JMS Message

    Consumer->>Router: route(message, config)
    Router-->>Consumer: List<RoutingDecision>

    alt No route matched
        Consumer->>DLQ: send(message, reason="no_route_matched")
        Consumer->>MQ: commit()
    else Routes matched
        loop For each RoutingDecision
            Consumer->>Transformer: transform(message, decision.transformRules)
            Transformer-->>Consumer: ProducerRecord
            Consumer->>Producer: send(record) [buffered]
        end

        Producer->>Kafka: produce(records) [with acks=all]
        Kafka-->>Producer: acknowledgements

        alt All acks received
            Consumer->>MQ: commit()
        else Kafka send failed (retries exhausted)
            Consumer->>MQ: rollback()
            Consumer->>DLQ: send(message, reason="kafka_publish_failed")
        end
    end
```

### 1.4 Deployment Model

**Target platform:** Kubernetes (any distribution — EKS, AKS, GKE, OpenShift).

Each deployment unit is a stateless pod containing a single MQ Bridge container image. State is held exclusively in MQ (browse cursors / message delivery counts) and Kafka (offsets, producer sequence numbers).

```
┌──────────────────────────────────────────────────┐
│  Kubernetes Namespace: mq-bridge                 │
│                                                  │
│  ┌────────────┐  ┌────────────┐  ┌────────────┐ │
│  │ Pod (1)    │  │ Pod (2)    │  │ Pod (3)    │ │
│  │ MQ Bridge  │  │ MQ Bridge  │  │ MQ Bridge  │ │
│  │ Container  │  │ Container  │  │ Container  │ │
│  └────────────┘  └────────────┘  └────────────┘ │
│        │               │               │         │
│        └───────────────┼───────────────┘         │
│                        │                         │
│  ┌─────────────────────┴───────────────────────┐ │
│  │ ConfigMap / Secret (mounted YAML + creds)   │ │
│  └─────────────────────────────────────────────┘ │
└──────────────────────────────────────────────────┘
```

**Scaling strategy:**

- **Horizontal scaling** — each pod picks up messages in competing-consumer fashion on the same queue(s). IBM MQ distributes messages across active consumers.
- **Per-queue concurrency** — within a pod, each queue subscription spawns `concurrency` listener threads (configurable 1–64). Each thread has its own JMS `Session` + `MessageConsumer`.
- **Pod autoscaling** — use Kubernetes HPA with custom Prometheus metric `mqbridge_mq_queue_depth` or `mqbridge_consumer_lag_seconds`.

**High availability:**

- Minimum 2 pods across availability zones via `topologySpreadConstraints`.
- MQ queue manager should be multi-instance or HA (native RDQM or MQ Operator).
- Kafka cluster minimum 3 brokers, `min.insync.replicas=2`.
- Liveness probe: `/health/live`. Readiness probe: `/health/ready` (checks both MQ and Kafka connectivity).

---

## 2. Configuration Model

### 2.1 Config Schema (YAML)

```yaml
# mqbridge-config.yaml — Master configuration schema
apiVersion: mqbridge/v1
kind: BridgeConfig

global:
  instanceId: "mq-bridge-prod-01"      # Unique instance identifier
  logLevel: INFO                         # TRACE | DEBUG | INFO | WARN | ERROR
  metricsPort: 9090                      # Prometheus scrape port
  adminPort: 8080                        # REST admin API port
  shutdownGracePeriodSeconds: 30         # Time to drain in-flight messages
  configReloadStrategy: hot              # hot | restart

# ─── MQ Connections ─────────────────────────────────────────────
mqConnections:
  - id: primary-qm
    host: mqhost.corp.internal
    port: 1414
    channel: APP.SVRCONN
    queueManager: QM_PROD_01
    transportType: CLIENT
    credentials:
      secretRef: mq-credentials          # K8s Secret name
      usernameKey: MQ_USER
      passwordKey: MQ_PASSWORD
    tls:
      enabled: true
      cipherSuite: TLS_AES_256_GCM_SHA384
      trustStorePath: /certs/mq/truststore.jks
      trustStorePasswordRef: mq-tls-secret
      keyStorePath: /certs/mq/keystore.jks     # mTLS (optional)
      keyStorePasswordRef: mq-tls-secret
    connectionPool:
      maxConnections: 10
      idleTimeoutSeconds: 300
      reconnectDelayMs: 5000
      reconnectMaxAttempts: -1            # -1 = infinite

# ─── Kafka Connections ──────────────────────────────────────────
kafkaConnections:
  - id: primary-kafka
    bootstrapServers: kafka-1:9093,kafka-2:9093,kafka-3:9093
    credentials:
      mechanism: SASL_SSL
      saslMechanism: SCRAM-SHA-512
      secretRef: kafka-credentials
      usernameKey: KAFKA_USER
      passwordKey: KAFKA_PASSWORD
    tls:
      enabled: true
      trustStorePath: /certs/kafka/truststore.pem
    producer:
      acks: all                           # all | 1 | 0
      idempotent: true
      maxInFlightPerConnection: 5
      batchSizeBytes: 65536
      lingerMs: 10
      compressionType: lz4               # none | gzip | snappy | lz4 | zstd
      retries: 2147483647                 # effectively infinite (bounded by timeout)
      deliveryTimeoutMs: 120000
      transactionalId: "mqbridge-${instanceId}"  # enables Kafka transactions
    schemaRegistry:
      url: https://schema-registry.corp.internal:8081
      credentials:
        secretRef: sr-credentials

# ─── Queue Subscriptions ───────────────────────────────────────
subscriptions:
  - id: orders-sub
    mqConnectionRef: primary-qm
    queue: ORDERS.INBOUND
    concurrency: 4                        # parallel listener threads
    prefetch: 10                          # messages buffered per thread
    batchSize: 1                          # messages per processing unit (1 = one-at-a-time)
    messageSelector: null                 # JMS selector expression (optional)
    receiveTimeoutMs: 5000
    transacted: true                      # use MQ local transactions

    # ─── Routing Rules (evaluated in order; first match wins unless multiMatch) ──
    routing:
      multiMatch: false                   # true = fan-out to ALL matching routes
      defaultAction: DLQ                  # DLQ | DROP | ROUTE_TO (fallback)
      rules:
        - id: route-orders-raw
          condition:
            type: always                  # always | header | body_jsonpath | composite
          targets:
            - kafkaConnectionRef: primary-kafka
              topic: orders.raw
              partitionKeyStrategy:
                type: header              # header | body_jsonpath | mqmd_field | static
                value: JMSCorrelationID

        - id: route-orders-priority
          condition:
            type: composite
            operator: AND
            conditions:
              - type: header
                headerName: JMSPriority
                operator: gte
                value: "7"
              - type: body_jsonpath
                expression: "$.orderType"
                operator: eq
                value: "EXPEDITED"
          targets:
            - kafkaConnectionRef: primary-kafka
              topic: orders.priority
              partitionKeyStrategy:
                type: body_jsonpath
                value: "$.orderId"

    # ─── Transformation Rules ──────────────────────────────────
    transform:
      mode: json_wrap                     # passthrough | json_wrap | custom_script
      jsonWrap:
        includeHeaders: true
        includeMQMD: true
        bodyEncoding: UTF-8               # UTF-8 | BASE64 (for binary)
        timestampFormat: ISO8601
        additionalFields:
          source: "mq-bridge"
          environment: "production"
      headerMapping:
        - from: JMSCorrelationID
          to: x-correlation-id
        - from: JMSMessageID
          to: x-mq-message-id
        - from: JMSTimestamp
          to: x-mq-timestamp
      valueSchema:
        format: AVRO                      # NONE | AVRO | PROTOBUF | JSON_SCHEMA
        subjectNameStrategy: TOPIC_NAME
        schemaId: null                    # null = auto-register
      keySchema:
        format: NONE

    # ─── Error Handling ────────────────────────────────────────
    errorHandling:
      retryPolicy:
        maxAttempts: 3
        backoff:
          type: exponential               # fixed | exponential | exponential_jitter
          initialDelayMs: 1000
          maxDelayMs: 30000
          multiplier: 2.0
      poisonMessage:
        strategy: DLQ_AFTER_RETRIES       # DLQ_AFTER_RETRIES | DROP | HALT
        backoffRedeliveryCount: 5         # MQ redelivery count before treating as poison
      dlq:
        type: kafka                       # kafka | mq | both
        kafkaTopic: mq-bridge.dlq
        kafkaConnectionRef: primary-kafka
        mqQueue: ORDERS.DLQ               # used if type is mq or both
        includeErrorMetadata: true        # adds error reason, stack trace, timestamp

    # ─── Idempotency & Ordering ────────────────────────────────
    idempotency:
      enabled: true
      dedupKeyStrategy:
        type: mqmd_field                  # header | body_jsonpath | mqmd_field | composite
        value: MessageId
      dedupWindowMinutes: 60              # TTL for dedup cache
      dedupStore: in_memory               # in_memory | redis

    ordering:
      guarantee: per_key                  # none | per_key | per_queue
      # per_key: same key always goes to same partition (natural Kafka behavior)
      # per_queue: single partition topic OR concurrency=1

    # ─── Delivery Mode ─────────────────────────────────────────
    delivery:
      mode: at_least_once                 # at_least_once | exactly_once_kafka_txn
      # exactly_once_kafka_txn: wraps Kafka sends in a transaction; commit MQ only after Kafka txn commit
```

### 2.2 Config Validation Rules

The Config Service validates on load and on every reload:

- All `*Ref` fields resolve to existing connection/secret definitions.
- Queue names follow IBM MQ naming rules (max 48 chars, valid charset).
- Kafka topics exist or `auto.create.topics.enable` is confirmed.
- JSONPath expressions compile without error.
- Schema registry is reachable if any route uses schema serialization.
- Retry `maxAttempts ≥ 1`, backoff `multiplier > 1.0` for exponential.
- `transactionalId` is unique per instance when `exactly_once_kafka_txn` is used.
- Concurrency × pod count ≤ MQ queue's `MAXDEPTH` (warning, not error).

---

## 3. Message Model

### 3.1 MQ → Kafka Mapping

```
┌────────────────────────┐         ┌──────────────────────────────┐
│      MQ JMS Message    │         │     Kafka ProducerRecord     │
├────────────────────────┤         ├──────────────────────────────┤
│ MQMD Headers           │────────▶│ Kafka Headers                │
│  - MessageId           │  mapped │  - x-mq-message-id           │
│  - CorrelationId       │────────▶│  - x-correlation-id          │
│  - PutTimestamp        │────────▶│  - x-mq-timestamp            │
│  - Format              │         │  - x-mq-format               │
│  - Priority            │         │  - x-mq-priority             │
│  - ReplyToQueue        │         │  - x-mq-reply-to             │
│  - UserIdentifier      │         │  - x-mq-user-id              │
│                        │         │                              │
│ JMS Properties         │────────▶│  - x-jms-{property-name}     │
│  (user-defined)        │         │                              │
├────────────────────────┤         ├──────────────────────────────┤
│ Body (bytes/text)      │────────▶│ Value                        │
│                        │         │  (see 3.2 for structure)     │
├────────────────────────┤         ├──────────────────────────────┤
│ Derived routing key    │────────▶│ Key (bytes)                  │
│                        │         │                              │
│                        │         │ Topic (from routing rules)   │
│                        │         │ Partition (from key hash)    │
│                        │         │ Timestamp (PutTimestamp)     │
└────────────────────────┘         └──────────────────────────────┘
```

### 3.2 Value Structure

**Mode: `passthrough`**

The Kafka record value is the raw MQ message body bytes, unmodified. Useful when downstream consumers understand the original format.

**Mode: `json_wrap`** (recommended default)

```json
{
  "meta": {
    "source": "mq-bridge",
    "environment": "production",
    "bridgeVersion": "1.4.2",
    "processedAt": "2025-02-06T14:32:11.456Z",
    "mqQueue": "ORDERS.INBOUND",
    "mqQueueManager": "QM_PROD_01"
  },
  "mqmd": {
    "messageId": "414D5120514D5F50524F445F30312020A1B2C3D4",
    "correlationId": "414D5120514D5F50524F445F30312020E5F6A7B8",
    "putTimestamp": "2025-02-06T14:32:10.123Z",
    "format": "MQSTR",
    "priority": 4,
    "persistence": "PERSISTENT",
    "replyToQueue": "ORDERS.REPLY",
    "userId": "svc_orders"
  },
  "headers": {
    "orderType": "STANDARD",
    "region": "US-EAST"
  },
  "body": {
    "orderId": "ORD-2025-0001",
    "customerId": "CUST-1234",
    "items": [
      { "sku": "WIDGET-A", "qty": 5 }
    ]
  }
}
```

When the body is non-JSON (binary), `body` becomes a base64 string and a `bodyEncoding: "BASE64"` field is added to `meta`.

**Mode: Schema Registry (Avro / Protobuf)**

When `valueSchema.format` is set, the transformer serializes the wrapped (or raw) value using the configured schema. The Kafka record value becomes schema-registry-aware wire-format bytes (magic byte + schema ID + payload).

### 3.3 Key Strategy

| Strategy | Key Value | Use Case |
|---|---|---|
| `header` | Value of specified JMS header (e.g., `JMSCorrelationID`) | Grouping related messages |
| `body_jsonpath` | Value extracted via JSONPath (e.g., `$.orderId`) | Business-key partitioning |
| `mqmd_field` | MQMD field (e.g., `MessageId`, `CorrelationId`) | Unique-message partitioning |
| `static` | Configured constant string | Single-partition scenarios |
| `composite` | Concatenation of multiple sources with separator | Composite business keys |

The key is serialized as UTF-8 bytes by default, or via key schema if configured.

### 3.4 Compression & Partitioning

- **Compression** is applied at the Kafka producer batch level (`compressionType` in config). Recommended: `lz4` for balanced throughput/CPU, `zstd` for best ratio.
- **Partitioning** uses Kafka's default `murmur2` hash on the record key. If the key is null (no key strategy), round-robin is used.
- For ordered processing, ensure all related messages share the same key so they land on the same partition.

---

## 4. Delivery Semantics

### 4.1 End-to-End Guarantee Modes

#### Mode 1: At-Least-Once (Default, Recommended)

```
┌──────────┐    ┌──────────────┐    ┌────────────┐
│  MQ Txn  │    │ Kafka Send   │    │  MQ Commit │
│  BEGIN   │───▶│ (acks=all,   │───▶│  (only on  │
│          │    │  idempotent)  │    │  Kafka ack)│
└──────────┘    └──────────────┘    └────────────┘
```

1. MQ consumer receives message within a **local MQ transaction** (`session.transacted = true`).
2. Message is routed and transformed.
3. Kafka producer sends record(s) with `acks=all` and `enable.idempotence=true`.
4. On successful Kafka acknowledgment: `session.commit()` → message removed from MQ.
5. On Kafka failure (retries exhausted): `session.rollback()` → message redelivered by MQ.

**Duplicate window:** If the process crashes after Kafka ack but before MQ commit, the message is redelivered and published again. This is bounded by the MQ redelivery and deduplicated by downstream consumers using the `x-mq-message-id` header or the dedup mechanism.

#### Mode 2: Exactly-Once (Kafka Transactions)

```
┌──────────┐    ┌───────────────────┐    ┌──────────────┐    ┌────────────┐
│  MQ Txn  │    │ Kafka Txn BEGIN   │    │ Kafka Send + │    │  MQ Commit │
│  BEGIN   │───▶│ (transactionalId) │───▶│ Txn COMMIT   │───▶│            │
└──────────┘    └───────────────────┘    └──────────────┘    └────────────┘
```

1. MQ consumer receives message in local transaction.
2. Kafka producer calls `beginTransaction()`.
3. All records for this message batch are sent within the transaction.
4. `commitTransaction()` is called. Kafka atomically makes all records visible.
5. MQ `session.commit()`.

**Trade-off:** Higher latency (~50–200ms per transaction), but downstream consumers with `isolation.level=read_committed` see exactly-once semantics for the Kafka side. The MQ-to-Kafka boundary is still at-least-once (no distributed XA), but the dedup window is extremely small.

### 4.2 MQ Transaction Boundaries

- Each listener thread maintains its own `JMS Session` with `transacted=true`.
- `batchSize=1` → one message per transaction (simplest, safest).
- `batchSize > 1` → multiple messages in a single MQ transaction, committed together. All messages in the batch must succeed on Kafka before MQ commit. Improves throughput but a single poison message poisons the batch.
- `receiveTimeoutMs` controls how long a `receive()` blocks before returning null and allowing the thread to check for shutdown signals.

### 4.3 Kafka Producer Configuration for Reliability

```properties
acks=all                          # Wait for all ISR replicas
enable.idempotence=true           # Prevent duplicates from producer retries
max.in.flight.requests.per.connection=5  # Safe with idempotence on
retries=2147483647                # Rely on delivery.timeout.ms for bounding
delivery.timeout.ms=120000        # 2-minute hard deadline
request.timeout.ms=30000
linger.ms=10                      # Micro-batch for throughput
batch.size=65536
```

### 4.4 Preventing Message Loss — Summary

| Failure Point | Protection |
|---|---|
| MQ message received but process crashes before Kafka send | MQ transaction rollback → auto-redelivery |
| Kafka broker rejects record | Producer retries with idempotence → no dupe on broker |
| Kafka send succeeds but MQ commit fails | Message redelivered → duplicate on Kafka (dedup at consumer) |
| Kafka cluster fully down | MQ rollback → message stays on queue → retried when Kafka recovers |
| Poison message (unparseable) | Redelivery count threshold → routed to DLQ |

---

## 5. Failure Scenarios & Recovery

### 5.1 Failure Matrix

| Scenario | Detection | Behavior | Recovery |
|---|---|---|---|
| **MQ queue manager down** | JMS `ExceptionListener`, connection health check | Consumer threads pause; exponential reconnect backoff | Auto-reconnect; readiness probe fails → no traffic |
| **MQ queue deleted** | `JMSException` MQRC 2085 | Log error; mark subscription unhealthy | Alert ops; re-create queue or update config |
| **Kafka broker(s) down** | Producer `TimeoutException` | MQ transactions rolled back; messages stay on queue | Kafka recovery → messages auto-drained |
| **Kafka all brokers down** | Producer initialization failure | MQ rollbacks; all processing paused | Backpressure on MQ; messages accumulate safely |
| **Schema registry down** | Serialization `IOException` | Route to DLQ or retry (configurable) | SR recovery → resume; cached schemas may allow continued operation |
| **Poison message** | Deserialization / routing exception; MQ backout count ≥ threshold | Route to DLQ with full error metadata | Manual inspection of DLQ; fix and replay |
| **Config change mid-stream** | File watcher / API trigger | In-flight messages complete with old config; new messages use new config | Graceful drain → apply new config → resume |
| **Network partition** | TCP timeouts, heartbeat failures | JMS auto-reconnect; Kafka producer retries | Connections restored → processing resumes |
| **Out of memory** | JVM OOM, container OOMKill | Pod restart by Kubernetes | MQ messages redelivered to surviving pods |
| **Disk full (logging)** | Filesystem checks | Log appender drops; processing continues | Alert → expand PV or rotate logs |

### 5.2 Poison Message Handling

```mermaid
flowchart TD
    A[Message received from MQ] --> B{Parse & validate}
    B -->|OK| C[Route & Transform]
    B -->|Exception| D{Redelivery count\n≥ threshold?}
    D -->|No| E[Rollback MQ txn\nMessage redelivered]
    D -->|Yes| F[Send to DLQ with\nerror metadata]
    F --> G[Commit MQ txn\nMessage removed]
    C --> H{Kafka publish}
    H -->|Success| I[Commit MQ txn]
    H -->|Failure after retries| J{Retry attempts\n≥ maxAttempts?}
    J -->|No| K[Rollback MQ txn]
    J -->|Yes| F
```

The DLQ record includes:

```json
{
  "error": {
    "reason": "DESERIALIZATION_FAILED",
    "exception": "com.fasterxml.jackson.core.JsonParseException",
    "message": "Unexpected character at position 42",
    "stackTrace": "...",
    "retryCount": 3,
    "firstFailedAt": "2025-02-06T14:32:10.123Z",
    "lastFailedAt": "2025-02-06T14:32:15.789Z"
  },
  "source": {
    "queue": "ORDERS.INBOUND",
    "queueManager": "QM_PROD_01",
    "subscriptionId": "orders-sub",
    "routeId": "route-orders-raw"
  },
  "originalMessage": {
    "mqmd": { "...": "..." },
    "headers": { "...": "..." },
    "bodyBase64": "dGhpcyBpcyBub3QgdmFsaWQganNvbg=="
  }
}
```

### 5.3 Replay & Backfill Strategy

1. **MQ-side replay:** If messages are still on the queue (backout queue or main queue with browse), re-process by resetting the consumer.
2. **Kafka-side replay:** DLQ topic messages can be replayed using a separate CLI tool (`mqbridge-replay`) that reads DLQ records, optionally fixes them, and republishes to the correct target topic.
3. **Full backfill:** For historical data, use IBM MQ's `dmpmqmsg` utility to export queue contents, then feed them through a dedicated backfill queue with its own subscription config and lower priority.

---

## 6. Observability

### 6.1 Metrics (Prometheus)

| Metric | Type | Labels | Description |
|---|---|---|---|
| `mqbridge_messages_consumed_total` | Counter | `queue`, `subscription_id` | Total messages consumed from MQ |
| `mqbridge_messages_published_total` | Counter | `topic`, `route_id` | Total messages published to Kafka |
| `mqbridge_messages_dlq_total` | Counter | `queue`, `reason` | Messages sent to DLQ |
| `mqbridge_message_processing_duration_seconds` | Histogram | `queue`, `route_id` | End-to-end latency (receive → Kafka ack) |
| `mqbridge_kafka_publish_duration_seconds` | Histogram | `topic` | Kafka send latency |
| `mqbridge_mq_connection_active` | Gauge | `connection_id` | 1 if connected, 0 if not |
| `mqbridge_mq_consumer_threads_active` | Gauge | `queue` | Active listener thread count |
| `mqbridge_kafka_producer_buffer_available_bytes` | Gauge | `connection_id` | Producer buffer space remaining |
| `mqbridge_retry_attempts_total` | Counter | `queue`, `route_id` | Total retry attempts |
| `mqbridge_dedup_hits_total` | Counter | `queue` | Duplicate messages suppressed |
| `mqbridge_config_reload_total` | Counter | `status` (success/failure) | Config reload events |
| `mqbridge_mq_queue_depth` | Gauge | `queue` | Current queue depth (polled) |

### 6.2 Structured Logging

All log entries are JSON-formatted with the following standard fields:

```json
{
  "timestamp": "2025-02-06T14:32:11.456Z",
  "level": "INFO",
  "logger": "com.corp.mqbridge.consumer.MqListener",
  "message": "Message published to Kafka",
  "correlationId": "414D5120514D5F50524F445F30312020E5F6A7B8",
  "mqMessageId": "414D5120514D5F50524F445F30312020A1B2C3D4",
  "queue": "ORDERS.INBOUND",
  "topic": "orders.raw",
  "partition": 7,
  "offset": 12489342,
  "routeId": "route-orders-raw",
  "subscriptionId": "orders-sub",
  "processingTimeMs": 12,
  "traceId": "abc123def456",
  "spanId": "789xyz",
  "thread": "mq-listener-orders-sub-3",
  "instanceId": "mq-bridge-prod-01"
}
```

Key log events: message received, route decision, transform applied, Kafka publish success/failure, DLQ send, MQ commit/rollback, config reload, connection state changes.

### 6.3 Distributed Tracing (OpenTelemetry)

Each message processing creates a trace with the following spans:

```
Trace: mqbridge.process
├── Span: mq.receive          (queue, messageId)
├── Span: route.evaluate       (matched routes count, decision)
├── Span: transform.apply      (mode, schema)
├── Span: kafka.produce        (topic, partition, offset)
│   └── Span: serialization    (format, schema subject)
└── Span: mq.commit            (commit/rollback)
```

Trace context is propagated to Kafka record headers (`traceparent`, `tracestate`) so downstream consumers can continue the trace.

**Integration:** Exports to any OTLP-compatible backend (Jaeger, Tempo, Datadog, New Relic).

---

## 7. Security & Compliance

### 7.1 Transport Security

| Connection | Encryption | Authentication |
|---|---|---|
| App → MQ | TLS 1.2+ (configurable cipher suites) | Username/password or mTLS client certificates |
| App → Kafka | TLS 1.2+ (mTLS recommended) | SASL/SCRAM-SHA-512 or mTLS |
| App → Schema Registry | HTTPS | HTTP Basic or OAuth2 token |
| Admin API | HTTPS (terminated at ingress) | Bearer token / mTLS |

### 7.2 Secrets Management

- All credentials stored in Kubernetes Secrets, referenced by `secretRef` in config.
- Supports external secret operators: AWS Secrets Manager, HashiCorp Vault, Azure Key Vault via CSI driver.
- No plaintext credentials in config files, logs, metrics, or error messages.
- TLS keystores/truststores mounted as read-only volumes.
- Secrets rotation: supported via K8s Secret update + config reload API.

### 7.3 RBAC & Access Control

- **Kubernetes RBAC:** ServiceAccount with minimal permissions (read ConfigMaps, Secrets).
- **MQ RBAC:** Service account granted `GET`, `BROWSE` on source queues; `PUT` on DLQ queues only. No admin authority.
- **Kafka ACLs:** Producer service account granted `WRITE` on target topics and `DESCRIBE` on cluster. No consumer group permissions needed.
- **Admin API RBAC:** Bearer token validation with role-based access (operator: read + reload; admin: full).

### 7.4 Audit Logging

All administrative actions are logged as audit events:

- Config reload (who, when, diff).
- Route inspection queries.
- Health check access (optional, for compliance).
- DLQ message replay (if via admin API).

Audit logs are emitted to a separate log stream (`mqbridge.audit`) and can be forwarded to SIEM.

### 7.5 PII Controls

- **Header redaction:** Configurable list of headers/fields to redact from logs and DLQ metadata.
- **Field-level encryption:** Optional per-route configuration to encrypt specific body fields before Kafka publish (using envelope encryption with KMS).
- **Encryption at rest:** Kafka topics with server-side encryption; MQ queue manager with filesystem encryption.
- **Data retention:** DLQ topic configured with `retention.ms` to auto-purge after configurable window.

---

## 8. API Surface

### 8.1 Endpoints

| Method | Path | Description |
|---|---|---|
| `GET` | `/health/live` | Liveness probe (process running) |
| `GET` | `/health/ready` | Readiness probe (MQ + Kafka connected) |
| `GET` | `/api/v1/config` | Return current running configuration |
| `POST` | `/api/v1/config/reload` | Trigger hot-reload of configuration |
| `POST` | `/api/v1/config/validate` | Validate a config without applying |
| `POST` | `/api/v1/routes/inspect` | Given a sample message, return routing decisions |
| `GET` | `/api/v1/subscriptions` | List active subscriptions and status |
| `GET` | `/api/v1/subscriptions/{id}/stats` | Per-subscription metrics |
| `GET` | `/metrics` | Prometheus metrics endpoint |

### 8.2 Example Requests & Responses

#### Health Check

```
GET /health/ready HTTP/1.1

200 OK
{
  "status": "UP",
  "checks": {
    "mq:primary-qm": { "status": "UP", "latencyMs": 3 },
    "kafka:primary-kafka": { "status": "UP", "latencyMs": 8 },
    "schemaRegistry": { "status": "UP", "latencyMs": 12 }
  },
  "uptime": "4d 12h 33m",
  "version": "1.4.2"
}
```

```
GET /health/ready HTTP/1.1

503 Service Unavailable
{
  "status": "DOWN",
  "checks": {
    "mq:primary-qm": { "status": "DOWN", "error": "JMSWMQ0018: Failed to connect", "lastUp": "2025-02-06T14:30:00Z" },
    "kafka:primary-kafka": { "status": "UP", "latencyMs": 8 }
  }
}
```

#### Config Reload

```
POST /api/v1/config/reload HTTP/1.1
Authorization: Bearer eyJhbGciOiJSUzI1NiIs...

200 OK
{
  "result": "APPLIED",
  "changesDetected": [
    "subscriptions.orders-sub.concurrency: 4 → 8",
    "subscriptions.orders-sub.routing.rules[1].condition.value: 7 → 5"
  ],
  "reloadedAt": "2025-02-06T14:35:22.001Z",
  "activeSubscriptions": 2
}
```

#### Config Validate

```
POST /api/v1/config/validate HTTP/1.1
Content-Type: application/yaml
Authorization: Bearer eyJhbGciOiJSUzI1NiIs...

<YAML body>

200 OK
{
  "valid": true,
  "warnings": [
    "subscriptions.orders-sub.concurrency=32 exceeds recommended max of 16"
  ]
}
```

```
POST /api/v1/config/validate HTTP/1.1

422 Unprocessable Entity
{
  "valid": false,
  "errors": [
    "kafkaConnections[0].bootstrapServers: unreachable after 5s timeout",
    "subscriptions[0].routing.rules[1].condition.expression: invalid JSONPath '$.invalid['"
  ]
}
```

#### Route Inspection

```
POST /api/v1/routes/inspect HTTP/1.1
Content-Type: application/json
Authorization: Bearer eyJhbGciOiJSUzI1NiIs...

{
  "subscriptionId": "orders-sub",
  "sampleMessage": {
    "headers": {
      "JMSPriority": "9",
      "JMSCorrelationID": "CORR-001"
    },
    "body": "{\"orderType\":\"EXPEDITED\",\"orderId\":\"ORD-2025-0042\"}"
  }
}

200 OK
{
  "matchedRoutes": [
    {
      "routeId": "route-orders-raw",
      "topic": "orders.raw",
      "partitionKey": "CORR-001",
      "reason": "condition type=always"
    },
    {
      "routeId": "route-orders-priority",
      "topic": "orders.priority",
      "partitionKey": "ORD-2025-0042",
      "reason": "JMSPriority(9) >= 7 AND $.orderType == EXPEDITED"
    }
  ],
  "transform": {
    "mode": "json_wrap",
    "schemaFormat": "AVRO"
  },
  "note": "multiMatch=false; only first route (route-orders-raw) would apply in production"
}
```

#### Subscription Stats

```
GET /api/v1/subscriptions/orders-sub/stats HTTP/1.1

200 OK
{
  "subscriptionId": "orders-sub",
  "queue": "ORDERS.INBOUND",
  "status": "ACTIVE",
  "activeThreads": 4,
  "stats": {
    "messagesConsumed": 1482933,
    "messagesPublished": 1482901,
    "messagesDLQ": 32,
    "duplicatesSuppressed": 7,
    "avgProcessingTimeMs": 8.3,
    "p99ProcessingTimeMs": 45.2,
    "lastMessageAt": "2025-02-06T14:35:21.891Z"
  }
}
```

---

## 9. Implementation Recommendation

### 9.1 Stack Selection

**Recommendation: Java 21 + Quarkus 3.x**

| Criterion | Quarkus | Spring Boot | Node.js | Python |
|---|---|---|---|---|
| IBM MQ JMS support | Native (JMS 3.0 + `com.ibm.mq:com.ibm.mq.allclient`) | Native | `ibmmq` npm (limited) | `pymqi` (C bindings, fragile) |
| Kafka client maturity | `kafka-clients` (Java) — gold standard | Same | `kafkajs` (good) / `node-rdkafka` | `confluent-kafka-python` (good) |
| Kafka transactions | Full support | Full support | Partial | Partial |
| Threading / concurrency | Virtual threads (Java 21) — lightweight, massive concurrency | Platform threads (heavier) | Event loop (single-threaded) | asyncio / threading (GIL) |
| Startup time | ~0.8s (native) / ~2s (JVM) | ~5–15s | ~0.5s | ~1s |
| Memory footprint | ~80MB (native) / ~200MB (JVM) | ~300–500MB | ~100MB | ~150MB |
| Schema registry integration | Confluent `kafka-avro-serializer` | Same | `@kafkajs/confluent-schema-registry` | `confluent-kafka` |
| Kubernetes native | Built-in health, config, metrics extensions | Actuator (good) | Manual | Manual |
| Observability | Micrometer + OTLP built-in | Micrometer + OTLP | OpenTelemetry SDK | OpenTelemetry SDK |
| GraalVM native image | First-class | Experimental | N/A | N/A |

**Why Quarkus over Spring Boot:** Faster startup (critical for pod scaling), lower memory (more pods per node), superior virtual threads integration for handling high MQ consumer concurrency without thread pool exhaustion, and first-class GraalVM native image support for minimal container footprint.

**Why Java over Node/Python:** The IBM MQ JMS client (`com.ibm.mq.allclient`) and the Apache Kafka Java client are the reference implementations. Kafka transactions are only fully supported in the Java client. Virtual threads eliminate the traditional Java concurrency disadvantage.

### 9.2 Key Libraries

```xml
<!-- Core -->
<dependency>
    <groupId>com.ibm.mq</groupId>
    <artifactId>com.ibm.mq.allclient</artifactId>       <!-- IBM MQ JMS client -->
    <version>9.4.1.0</version>
</dependency>
<dependency>
    <groupId>org.apache.kafka</groupId>
    <artifactId>kafka-clients</artifactId>                <!-- Kafka producer -->
    <version>3.7.0</version>
</dependency>
<dependency>
    <groupId>io.confluent</groupId>
    <artifactId>kafka-avro-serializer</artifactId>        <!-- Schema registry -->
    <version>7.6.0</version>
</dependency>

<!-- Quarkus Extensions -->
<dependency>
    <groupId>io.quarkus</groupId>
    <artifactId>quarkus-rest-jackson</artifactId>         <!-- Admin REST API -->
</dependency>
<dependency>
    <groupId>io.quarkus</groupId>
    <artifactId>quarkus-micrometer-registry-prometheus</artifactId> <!-- Metrics -->
</dependency>
<dependency>
    <groupId>io.quarkus</groupId>
    <artifactId>quarkus-opentelemetry</artifactId>        <!-- Tracing -->
</dependency>
<dependency>
    <groupId>io.quarkus</groupId>
    <artifactId>quarkus-smallrye-health</artifactId>      <!-- Health probes -->
</dependency>

<!-- Utility -->
<dependency>
    <groupId>com.jayway.jsonpath</groupId>
    <artifactId>json-path</artifactId>                    <!-- JSONPath eval -->
    <version>2.9.0</version>
</dependency>
<dependency>
    <groupId>org.yaml</groupId>
    <artifactId>snakeyaml</artifactId>                    <!-- Config parsing -->
</dependency>
```

### 9.3 Threading & Concurrency Model

```
┌─────────────────────────────────────────────────────────┐
│ JVM (Virtual Threads via Executors.newVirtualThreadPerTask)  │
│                                                         │
│  ┌─ Subscription: orders-sub (concurrency=4) ─────────┐│
│  │  VThread-1: MQ Session → receive → route → send    ││
│  │  VThread-2: MQ Session → receive → route → send    ││
│  │  VThread-3: MQ Session → receive → route → send    ││
│  │  VThread-4: MQ Session → receive → route → send    ││
│  └─────────────────────────────────────────────────────┘│
│                                                         │
│  ┌─ Subscription: events-sub (concurrency=2) ─────────┐│
│  │  VThread-5: MQ Session → receive → route → send    ││
│  │  VThread-6: MQ Session → receive → route → send    ││
│  └─────────────────────────────────────────────────────┘│
│                                                         │
│  ┌─ Shared Kafka Producer Pool ───────────────────────┐│
│  │  KafkaProducer[primary-kafka] (thread-safe)        ││
│  │  Internal I/O thread + batch sender thread         ││
│  └─────────────────────────────────────────────────────┘│
│                                                         │
│  ┌─ Admin API (Vert.x event loop) ───────────────────┐│
│  │  Non-blocking REST handlers                        ││
│  └─────────────────────────────────────────────────────┘│
└─────────────────────────────────────────────────────────┘
```

Each virtual thread owns an independent MQ `Session` and `MessageConsumer` (JMS sessions are single-threaded by spec). The `KafkaProducer` is thread-safe and shared across all virtual threads for a given Kafka connection.

### 9.4 Pseudo-Code: Main Processing Loop

```java
/**
 * Core message processing loop — runs on each virtual thread per subscription.
 * Each thread has its own JMS Session (transacted) and MessageConsumer.
 */
public class MqListenerTask implements Runnable {

    private final SubscriptionConfig config;
    private final Router router;
    private final TransformerFactory transformerFactory;
    private final KafkaProducerPool kafkaPool;
    private final DlqManager dlqManager;
    private final MeterRegistry metrics;
    private final Tracer tracer;
    private volatile boolean running = true;

    @Override
    public void run() {
        // 1. Establish MQ connection and session
        JmsConnection connection = MqConnectionFactory.create(config.mqConnectionRef());
        Session session = connection.createSession(true, Session.SESSION_TRANSACTED); // transacted
        MessageConsumer consumer = session.createConsumer(
            session.createQueue(config.queue()),
            config.messageSelector()  // nullable JMS selector
        );

        log.info("Listener started", kv("queue", config.queue()),
                 kv("subscriptionId", config.id()));

        while (running) {
            Span span = tracer.spanBuilder("mqbridge.process").startSpan();
            try (Scope scope = span.makeCurrent()) {

                // 2. Receive message (blocks up to timeout)
                Message mqMessage = consumer.receive(config.receiveTimeoutMs());
                if (mqMessage == null) continue;  // timeout, loop to check running flag

                Timer.Sample timer = Timer.start(metrics);
                String correlationId = mqMessage.getJMSCorrelationID();
                span.setAttribute("mq.queue", config.queue());
                span.setAttribute("mq.correlationId", correlationId);

                metrics.counter("mqbridge_messages_consumed_total",
                    "queue", config.queue(),
                    "subscription_id", config.id()
                ).increment();

                // 3. Check poison message threshold
                int redeliveryCount = mqMessage.getIntProperty("JMSXDeliveryCount");
                if (redeliveryCount > config.errorHandling().poisonMessage().backoffRedeliveryCount()) {
                    log.warn("Poison message detected", kv("redeliveryCount", redeliveryCount),
                             kv("correlationId", correlationId));
                    dlqManager.send(mqMessage, "POISON_MESSAGE_THRESHOLD",
                                    "Redelivery count " + redeliveryCount + " exceeds threshold");
                    session.commit();  // remove from source queue
                    continue;
                }

                // 4. Route
                List<RoutingDecision> decisions = router.evaluate(mqMessage, config.routing());

                if (decisions.isEmpty()) {
                    handleNoRoute(mqMessage, session, config, correlationId);
                    continue;
                }

                // 5. Transform & publish for each matched route
                List<Future<RecordMetadata>> futures = new ArrayList<>();

                for (RoutingDecision decision : decisions) {
                    // 5a. Transform
                    Transformer transformer = transformerFactory.create(config.transform(), decision);
                    ProducerRecord<byte[], byte[]> record = transformer.transform(mqMessage, decision);

                    // Inject trace context into Kafka headers
                    OpenTelemetry.getPropagators().getTextMapPropagator()
                        .inject(Context.current(), record.headers(), KafkaHeaderSetter.INSTANCE);

                    // 5b. Idempotency check
                    if (config.idempotency().enabled()) {
                        String dedupKey = DedupKeyExtractor.extract(mqMessage, config.idempotency());
                        if (dedupStore.exists(dedupKey)) {
                            log.info("Duplicate suppressed", kv("dedupKey", dedupKey));
                            metrics.counter("mqbridge_dedup_hits_total", "queue", config.queue()).increment();
                            session.commit();
                            continue;
                        }
                    }

                    // 5c. Send to Kafka
                    KafkaProducer<byte[], byte[]> producer = kafkaPool.get(decision.kafkaConnectionRef());
                    futures.add(producer.send(record));
                }

                // 6. Await all Kafka acknowledgments
                boolean allSuccess = true;
                for (Future<RecordMetadata> future : futures) {
                    try {
                        RecordMetadata metadata = future.get(
                            config.kafkaConnection().producer().deliveryTimeoutMs(),
                            TimeUnit.MILLISECONDS
                        );
                        span.setAttribute("kafka.topic", metadata.topic());
                        span.setAttribute("kafka.partition", metadata.partition());
                        span.setAttribute("kafka.offset", metadata.offset());

                        metrics.counter("mqbridge_messages_published_total",
                            "topic", metadata.topic(),
                            "route_id", decisions.get(0).routeId()
                        ).increment();

                    } catch (ExecutionException | TimeoutException e) {
                        log.error("Kafka publish failed", kv("correlationId", correlationId), e);
                        allSuccess = false;
                        break;
                    }
                }

                // 7. Commit or rollback MQ transaction
                if (allSuccess) {
                    // Record dedup key after successful publish
                    if (config.idempotency().enabled()) {
                        String dedupKey = DedupKeyExtractor.extract(mqMessage, config.idempotency());
                        dedupStore.put(dedupKey, config.idempotency().dedupWindowMinutes());
                    }
                    session.commit();
                    timer.stop(metrics.timer("mqbridge_message_processing_duration_seconds",
                        "queue", config.queue(), "route_id", decisions.get(0).routeId()));
                } else {
                    session.rollback();
                    log.warn("MQ transaction rolled back", kv("correlationId", correlationId));
                }

            } catch (JMSException e) {
                log.error("MQ error in listener loop", e);
                span.recordException(e);
                handleMqError(session, e);
            } catch (Exception e) {
                log.error("Unexpected error in listener loop", e);
                span.recordException(e);
                safeRollback(session);
            } finally {
                span.end();
            }
        }

        // Graceful shutdown
        closeQuietly(consumer, session, connection);
        log.info("Listener stopped", kv("queue", config.queue()));
    }

    private void handleNoRoute(Message msg, Session session,
                                SubscriptionConfig config, String corrId) throws JMSException {
        switch (config.routing().defaultAction()) {
            case DLQ -> {
                dlqManager.send(msg, "NO_ROUTE_MATCHED", "No routing rules matched");
                session.commit();
            }
            case DROP -> {
                log.warn("Message dropped (no route)", kv("correlationId", corrId));
                session.commit();
            }
            default -> session.rollback();
        }
    }

    public void shutdown() {
        this.running = false;
    }
}
```

```java
/**
 * Router — evaluates routing rules against a JMS message.
 */
public class Router {

    public List<RoutingDecision> evaluate(Message message, RoutingConfig config) {
        List<RoutingDecision> matched = new ArrayList<>();

        for (RoutingRule rule : config.rules()) {
            if (evaluateCondition(message, rule.condition())) {
                for (TargetConfig target : rule.targets()) {
                    String key = extractPartitionKey(message, target.partitionKeyStrategy());
                    matched.add(new RoutingDecision(rule.id(), target, key));
                }
                if (!config.multiMatch()) {
                    break;  // first-match mode
                }
            }
        }
        return matched;
    }

    private boolean evaluateCondition(Message msg, Condition condition) {
        return switch (condition.type()) {
            case ALWAYS -> true;
            case HEADER -> evaluateHeaderCondition(msg, condition);
            case BODY_JSONPATH -> evaluateJsonPathCondition(msg, condition);
            case COMPOSITE -> evaluateComposite(msg, condition);
        };
    }
}
```

```java
/**
 * Application bootstrap — starts all listener tasks.
 */
@ApplicationScoped
public class BridgeLifecycle {

    @Inject ConfigService configService;
    @Inject Router router;
    @Inject TransformerFactory transformerFactory;
    @Inject KafkaProducerPool kafkaPool;
    @Inject DlqManager dlqManager;

    private final List<MqListenerTask> tasks = new CopyOnWriteArrayList<>();
    private ExecutorService executor;

    void onStart(@Observes StartupEvent ev) {
        executor = Executors.newVirtualThreadPerTaskExecutor();
        BridgeConfig config = configService.load();

        for (SubscriptionConfig sub : config.subscriptions()) {
            for (int i = 0; i < sub.concurrency(); i++) {
                MqListenerTask task = new MqListenerTask(
                    sub, router, transformerFactory, kafkaPool, dlqManager, metrics, tracer
                );
                tasks.add(task);
                executor.submit(task);
            }
        }
        log.info("MQ Bridge started", kv("subscriptions", config.subscriptions().size()),
                 kv("totalThreads", tasks.size()));
    }

    void onStop(@Observes ShutdownEvent ev) {
        log.info("Shutting down MQ Bridge");
        tasks.forEach(MqListenerTask::shutdown);
        executor.shutdown();
        executor.awaitTermination(
            configService.global().shutdownGracePeriodSeconds(), TimeUnit.SECONDS
        );
    }
}
```

---

## 10. Example Configs

### 10.1 Simple: 1 Queue → 1 Topic Pass-Through

A minimal configuration that reads from a single MQ queue and publishes raw messages to a single Kafka topic with no transformation.

```yaml
apiVersion: mqbridge/v1
kind: BridgeConfig

global:
  instanceId: "mq-bridge-simple-01"
  logLevel: INFO
  metricsPort: 9090
  adminPort: 8080
  shutdownGracePeriodSeconds: 15

mqConnections:
  - id: dev-qm
    host: mq-dev.corp.internal
    port: 1414
    channel: DEV.APP.SVRCONN
    queueManager: QM_DEV_01
    credentials:
      secretRef: mq-dev-credentials
      usernameKey: MQ_USER
      passwordKey: MQ_PASSWORD
    tls:
      enabled: false
    connectionPool:
      maxConnections: 2

kafkaConnections:
  - id: dev-kafka
    bootstrapServers: kafka-dev:9092
    tls:
      enabled: false
    producer:
      acks: all
      idempotent: true
      compressionType: lz4
      batchSizeBytes: 16384
      lingerMs: 5

subscriptions:
  - id: events-passthrough
    mqConnectionRef: dev-qm
    queue: APP.EVENTS
    concurrency: 2
    prefetch: 5
    batchSize: 1
    transacted: true

    routing:
      multiMatch: false
      defaultAction: DLQ
      rules:
        - id: all-to-events-topic
          condition:
            type: always
          targets:
            - kafkaConnectionRef: dev-kafka
              topic: app.events.raw
              partitionKeyStrategy:
                type: mqmd_field
                value: CorrelationId

    transform:
      mode: passthrough

    errorHandling:
      retryPolicy:
        maxAttempts: 3
        backoff:
          type: fixed
          initialDelayMs: 2000
      poisonMessage:
        strategy: DLQ_AFTER_RETRIES
        backoffRedeliveryCount: 5
      dlq:
        type: kafka
        kafkaTopic: mq-bridge.dlq
        kafkaConnectionRef: dev-kafka

    idempotency:
      enabled: false

    ordering:
      guarantee: none

    delivery:
      mode: at_least_once
```

### 10.2 Advanced: 1 Queue → Multiple Topics with Conditional Routing, Transform, DLQ

A production configuration demonstrating conditional routing, fan-out, JSON wrapping with Avro serialization, dedup, and comprehensive error handling.

```yaml
apiVersion: mqbridge/v1
kind: BridgeConfig

global:
  instanceId: "mq-bridge-prod-01"
  logLevel: INFO
  metricsPort: 9090
  adminPort: 8080
  shutdownGracePeriodSeconds: 30
  configReloadStrategy: hot

mqConnections:
  - id: prod-qm
    host: mq-prod-1.corp.internal
    port: 1414
    channel: PROD.APP.SVRCONN
    queueManager: QM_PROD_01
    transportType: CLIENT
    credentials:
      secretRef: mq-prod-credentials
      usernameKey: MQ_USER
      passwordKey: MQ_PASSWORD
    tls:
      enabled: true
      cipherSuite: TLS_AES_256_GCM_SHA384
      trustStorePath: /certs/mq/truststore.jks
      trustStorePasswordRef: mq-tls-password
      keyStorePath: /certs/mq/keystore.jks
      keyStorePasswordRef: mq-tls-password
    connectionPool:
      maxConnections: 10
      idleTimeoutSeconds: 300
      reconnectDelayMs: 5000
      reconnectMaxAttempts: -1

kafkaConnections:
  - id: prod-kafka
    bootstrapServers: kafka-prod-1:9093,kafka-prod-2:9093,kafka-prod-3:9093
    credentials:
      mechanism: SASL_SSL
      saslMechanism: SCRAM-SHA-512
      secretRef: kafka-prod-credentials
      usernameKey: KAFKA_USER
      passwordKey: KAFKA_PASSWORD
    tls:
      enabled: true
      trustStorePath: /certs/kafka/ca.pem
    producer:
      acks: all
      idempotent: true
      maxInFlightPerConnection: 5
      batchSizeBytes: 65536
      lingerMs: 10
      compressionType: zstd
      retries: 2147483647
      deliveryTimeoutMs: 120000
      transactionalId: "mqbridge-prod-01"
    schemaRegistry:
      url: https://schema-registry.corp.internal:8081
      credentials:
        secretRef: sr-credentials

subscriptions:
  - id: trade-events
    mqConnectionRef: prod-qm
    queue: TRADE.EVENTS.INBOUND
    concurrency: 8
    prefetch: 10
    batchSize: 1
    receiveTimeoutMs: 5000
    transacted: true

    routing:
      multiMatch: true                   # Fan-out: message can go to MULTIPLE topics
      defaultAction: DLQ
      rules:
        # Rule 1: ALL trade events go to the raw archive topic
        - id: route-trade-archive
          condition:
            type: always
          targets:
            - kafkaConnectionRef: prod-kafka
              topic: trades.archive.raw
              partitionKeyStrategy:
                type: body_jsonpath
                value: "$.tradeId"

        # Rule 2: FX trades go to a dedicated topic
        - id: route-fx-trades
          condition:
            type: composite
            operator: AND
            conditions:
              - type: body_jsonpath
                expression: "$.assetClass"
                operator: eq
                value: "FX"
              - type: header
                headerName: JMS_IBM_Format
                operator: eq
                value: "MQSTR"
          targets:
            - kafkaConnectionRef: prod-kafka
              topic: trades.fx
              partitionKeyStrategy:
                type: composite
                separator: ":"
                parts:
                  - type: body_jsonpath
                    value: "$.currencyPair"
                  - type: body_jsonpath
                    value: "$.tradeDate"

        # Rule 3: High-value trades (> $1M notional) go to risk topic
        - id: route-high-value
          condition:
            type: body_jsonpath
            expression: "$.notionalAmount"
            operator: gte
            value: "1000000"
          targets:
            - kafkaConnectionRef: prod-kafka
              topic: trades.risk.high-value
              partitionKeyStrategy:
                type: body_jsonpath
                value: "$.counterpartyId"

        # Rule 4: Failed/rejected trades go to exception topic
        - id: route-trade-exceptions
          condition:
            type: composite
            operator: OR
            conditions:
              - type: body_jsonpath
                expression: "$.status"
                operator: in
                value: "REJECTED,FAILED,CANCELLED"
              - type: header
                headerName: X-TradeException
                operator: exists
          targets:
            - kafkaConnectionRef: prod-kafka
              topic: trades.exceptions
              partitionKeyStrategy:
                type: body_jsonpath
                value: "$.tradeId"

    transform:
      mode: json_wrap
      jsonWrap:
        includeHeaders: true
        includeMQMD: true
        bodyEncoding: UTF-8
        timestampFormat: ISO8601
        additionalFields:
          source: "mq-bridge"
          environment: "production"
          dataClassification: "CONFIDENTIAL"
      headerMapping:
        - from: JMSCorrelationID
          to: x-correlation-id
        - from: JMSMessageID
          to: x-mq-message-id
        - from: JMSTimestamp
          to: x-mq-timestamp
        - from: X-TradeSource
          to: x-trade-source
        - from: X-BusinessDate
          to: x-business-date
      piiRedaction:
        fields:
          - "$.trader.ssn"
          - "$.counterparty.taxId"
        strategy: SHA256_HASH             # REMOVE | MASK | SHA256_HASH
      valueSchema:
        format: AVRO
        subjectNameStrategy: TOPIC_RECORD_NAME
        schemaId: null
      keySchema:
        format: NONE

    errorHandling:
      retryPolicy:
        maxAttempts: 5
        backoff:
          type: exponential_jitter
          initialDelayMs: 500
          maxDelayMs: 60000
          multiplier: 2.0
      poisonMessage:
        strategy: DLQ_AFTER_RETRIES
        backoffRedeliveryCount: 5
      dlq:
        type: both                        # Send to BOTH Kafka DLQ and MQ backout queue
        kafkaTopic: mq-bridge.trades.dlq
        kafkaConnectionRef: prod-kafka
        mqQueue: TRADE.EVENTS.DLQ
        includeErrorMetadata: true

    idempotency:
      enabled: true
      dedupKeyStrategy:
        type: composite
        separator: ":"
        parts:
          - type: mqmd_field
            value: MessageId
          - type: body_jsonpath
            value: "$.tradeId"
      dedupWindowMinutes: 120
      dedupStore: redis
      redisConfig:
        secretRef: redis-credentials
        host: redis-prod.corp.internal
        port: 6379
        db: 3

    ordering:
      guarantee: per_key                  # All messages for same tradeId go to same partition

    delivery:
      mode: exactly_once_kafka_txn
```

---

## Appendix A: Glossary

| Term | Definition |
|---|---|
| **MQMD** | MQ Message Descriptor — fixed header on every MQ message containing metadata |
| **DLQ** | Dead Letter Queue — destination for messages that cannot be processed |
| **ISR** | In-Sync Replicas — Kafka brokers that are caught up with the leader |
| **mTLS** | Mutual TLS — both client and server present certificates |
| **Idempotent Producer** | Kafka feature preventing duplicate records from producer retries |
| **Virtual Threads** | Java 21 lightweight threads (Project Loom) — millions can run concurrently |
| **JSONPath** | Query language for extracting data from JSON documents |
| **Backout count** | MQ's counter for how many times a message has been rolled back and redelivered |

## Appendix B: Kafka Topic Configuration Recommendations

```properties
# Production topic defaults for bridge-managed topics
num.partitions=12
replication.factor=3
min.insync.replicas=2
retention.ms=604800000          # 7 days
cleanup.policy=delete
compression.type=producer       # honor producer compression
message.timestamp.type=CreateTime

# DLQ topic
retention.ms=2592000000         # 30 days (longer retention for investigation)
```
