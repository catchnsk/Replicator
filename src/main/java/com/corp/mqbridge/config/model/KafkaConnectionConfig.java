package com.corp.mqbridge.config.model;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonProperty;

@JsonIgnoreProperties(ignoreUnknown = true)
public record KafkaConnectionConfig(
        @JsonProperty("id") String id,
        @JsonProperty("bootstrapServers") String bootstrapServers,
        @JsonProperty("credentials") KafkaCredentialsConfig credentials,
        @JsonProperty("tls") TlsConfig tls,
        @JsonProperty("producer") KafkaProducerConfig producer,
        @JsonProperty("schemaRegistry") SchemaRegistryConfig schemaRegistry
) {}
