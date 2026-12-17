package com.ministream.storage;

/**
 * A record a producer wants to append. It has no offset yet because the log assigns one.
 * A negative timestamp means the broker should stamp it with the time it was appended.
 */
public record NewRecord(long timestamp, byte[] key, byte[] value) {
}
