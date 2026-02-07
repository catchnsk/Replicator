# ═══════════════════════════════════════════════════════════════════
# MQ Kafka Bridge — Multi-stage Dockerfile
# ═══════════════════════════════════════════════════════════════════

# ── Stage 1: Build ──────────────────────────────────────────────
FROM maven:3.9.9-eclipse-temurin-21-alpine AS build

WORKDIR /app
COPY pom.xml .
# Download dependencies first (cached layer)
RUN mvn dependency:go-offline -B

COPY src ./src
RUN mvn package -DskipTests -B

# ── Stage 2: Runtime ────────────────────────────────────────────
FROM eclipse-temurin:21-jre-alpine

ARG APP_VERSION=1.0.0

LABEL maintainer="platform-engineering@corp.com" \
      version="${APP_VERSION}" \
      description="MQ Kafka Bridge — IBM MQ to Apache Kafka message replicator"

# Create non-root user
RUN addgroup -S mqbridge && adduser -S mqbridge -G mqbridge

WORKDIR /app

# Copy Quarkus artifacts
COPY --from=build /app/target/quarkus-app/lib/ ./lib/
COPY --from=build /app/target/quarkus-app/*.jar ./
COPY --from=build /app/target/quarkus-app/app/ ./app/
COPY --from=build /app/target/quarkus-app/quarkus/ ./quarkus/

# Create directories for config and certs
RUN mkdir -p /config /certs/mq /certs/kafka && \
    chown -R mqbridge:mqbridge /app /config /certs

USER mqbridge

# JVM settings optimized for containers
ENV JAVA_OPTS="-XX:+UseContainerSupport \
    -XX:MaxRAMPercentage=75.0 \
    -XX:InitialRAMPercentage=50.0 \
    -XX:+UseZGC \
    -XX:+ZGenerational \
    -Djava.util.logging.manager=org.jboss.logmanager.LogManager"

EXPOSE 8080 9090

HEALTHCHECK --interval=30s --timeout=5s --start-period=30s --retries=3 \
    CMD wget -qO- http://localhost:8080/health/live || exit 1

ENTRYPOINT ["sh", "-c", "java $JAVA_OPTS -jar /app/quarkus-run.jar"]
