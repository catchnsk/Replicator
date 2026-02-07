Quarkus vs Spring integration 

Great question — and it's the right one to ask before committing. Let me give you the honest, engineering-grounded case.

## The core argument: this is a **messaging pipeline**, not an integration orchestration

Spring Integration shines when you need to wire together dozens of Enterprise Integration Patterns (EIPs) — splitters, aggregators, content-based routers, scatter-gather, claim-check — using a declarative DSL. It gives you a visual flow of channels and adapters.

But for MQ Bridge, the actual processing pipeline is dead simple: **receive → route → transform → send → commit**. You don't need Spring Integration's channel abstraction layer sitting between every step. What you *do* need is raw throughput, tight control over JMS transactions, and Kafka producer semantics — and that's where Spring Integration actually gets in your way.

## The five arguments that matter in production

**1. Virtual threads vs. Spring Integration's channel threading model**

This is the killer differentiator. Spring Integration's message channels use a fixed `TaskExecutor` thread pool. When you have 8 subscriptions × 16 concurrency = 128 listener threads, each blocking on `consumer.receive()`, you're pinning 128 platform threads (~1MB stack each = 128MB just in thread stacks). Scale to 512 concurrent listeners across pods and you're burning half a gigabyte on thread stacks alone.

With Quarkus + virtual threads, those 512 listeners consume roughly 512KB total. Each virtual thread parks efficiently during the blocking `receive()` call, yields the carrier thread, and resumes on completion. This is not a marginal improvement — it changes what's economically feasible per pod.

Spring Boot 3.2+ does support virtual threads, but Spring Integration's internal `DirectChannel` and `ExecutorChannel` abstractions weren't designed for them. You'd be fighting the framework.

**2. JMS transaction boundary control**

In this design, the MQ transaction boundary is *critical* — you need to commit the MQ session only after Kafka acknowledges, and rollback on failure. With Spring Integration's JMS inbound adapter, the transaction is managed by the framework's `MessageListenerContainer`. You lose fine-grained control over exactly when `session.commit()` and `session.rollback()` happen relative to the Kafka `Future.get()`.

With raw JMS + KafkaProducer (which is what the Quarkus implementation uses), you own the transaction lifecycle explicitly:

```
MQ txn BEGIN → Kafka send → await ack → MQ commit
                                       → MQ rollback (on failure)
```

Spring Integration's transaction management with `ChainedTransactionManager` or `JmsTransactionManager` adds complexity and doesn't naturally coordinate with Kafka's non-XA producer. You'd end up writing custom `TransactionSynchronization` callbacks that essentially replicate what our explicit code already does more clearly.

**3. Kafka transactions (exactly-once) are a non-starter in Spring Integration**

The exactly-once mode requires calling `beginTransaction()`, sending records, then `commitTransaction()` on the KafkaProducer — coordinated with MQ's local transaction. Spring Integration's Kafka outbound adapter wraps the producer behind `KafkaTemplate`, and while Spring Kafka does support transactions via `KafkaTransactionManager`, chaining that with a JMS transaction across two non-XA resources in Spring Integration's flow is fragile. You'd need a custom `MessageHandler` that essentially bypasses the framework.

In the Quarkus implementation, it's 6 lines of explicit code in `MqListenerTask`.

**4. Startup time and memory footprint in Kubernetes**

| Metric | Quarkus (JVM) | Spring Boot + Spring Integration |
|---|---|---|
| Startup | ~2s | ~8–15s |
| Memory (idle) | ~180MB | ~350–500MB |
| Memory (128 listeners) | ~220MB | ~500–700MB |

In Kubernetes with HPA, startup time directly impacts how fast you can scale out when queue depth spikes. A 2-second startup means your new pod is draining messages almost immediately. A 12-second startup means messages are accumulating for 12 seconds while Spring scans components, initializes the integration context, and wires channels.

With 10 pods at 500MB each (Spring) vs 220MB each (Quarkus), you're saving ~2.8GB of cluster memory — that's real cost in aPaaS.

**5. Operational simplicity — less magic, more debuggability**

Spring Integration introduces its own abstraction layer: `MessageChannel`, `MessageHandler`, `IntegrationFlow`, `@ServiceActivator`, `@Transformer`, `@Router`. When something goes wrong at 3 AM — say a message is silently being dropped or the transaction isn't committing — you're debugging through Spring's channel interceptor chain, error channel routing, and transaction proxy layers.

In the Quarkus implementation, the entire message lifecycle is in one class (`MqListenerTask.java`, ~250 lines). The processing loop is linear and explicit. When a production issue occurs, you look at one file and the trace spans tell you exactly where it failed.

## When Spring Integration *would* be the right choice

To be fair, you'd pick Spring Integration if the requirements were different: if you needed to orchestrate complex multi-step flows (e.g., receive from MQ → enrich from REST API → split batch → aggregate responses → route to 5 different systems with different protocols). Spring Integration's EIP DSL would save significant effort there.

But for a high-throughput, single-purpose **MQ → Kafka replicator** with tight transaction control, Spring Integration is an abstraction layer that adds weight without adding value.

## The one-liner pitch

> Spring Integration is an integration *framework* — Quarkus + raw JMS/Kafka gives you an integration *engine*. For a pipeline this focused, you want the engine.

Want me to put together a comparison matrix document you can use to justify this to stakeholders?