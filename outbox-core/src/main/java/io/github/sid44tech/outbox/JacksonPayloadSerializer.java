package io.github.sid44tech.outbox;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;

/**
 * Serializes payloads to JSON. Strings are assumed to already be serialized and are
 * passed through untouched.
 */
public class JacksonPayloadSerializer implements PayloadSerializer {

    private final ObjectMapper objectMapper;

    public JacksonPayloadSerializer(ObjectMapper objectMapper) {
        this.objectMapper = objectMapper;
    }

    @Override
    public String serialize(Object payload) {
        if (payload instanceof CharSequence text) {
            return text.toString();
        }
        try {
            return objectMapper.writeValueAsString(payload);
        }
        catch (JsonProcessingException e) {
            throw new IllegalArgumentException("Could not serialize outbox payload of type "
                    + payload.getClass().getName(), e);
        }
    }
}
