package com.corp.mqbridge.config.model;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonProperty;
import java.util.Map;

@JsonIgnoreProperties(ignoreUnknown = true)
public record JsonWrapConfig(
        @JsonProperty("includeHeaders") boolean includeHeaders,
        @JsonProperty("includeMQMD") boolean includeMQMD,
        @JsonProperty("bodyEncoding") String bodyEncoding,
        @JsonProperty("timestampFormat") String timestampFormat,
        @JsonProperty("additionalFields") Map<String, String> additionalFields
) {
    public JsonWrapConfig {
        if (bodyEncoding == null) bodyEncoding = "UTF-8";
        if (timestampFormat == null) timestampFormat = "ISO8601";
    }
}
