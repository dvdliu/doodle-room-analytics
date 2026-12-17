package com.ministream.client;

import java.nio.charset.StandardCharsets;

/** A record returned by {@link Consumer#poll}. */
public record ConsumerRecord(String topic, int partition, long offset, long timestamp, byte[] key, byte[] value) {

    public String keyString() {
        return key == null ? null : new String(key, StandardCharsets.UTF_8);
    }

    public String valueString() {
        return value == null ? null : new String(value, StandardCharsets.UTF_8);
    }
}
