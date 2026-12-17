package com.ministream.stream;

/**
 * The result of one window for one key.
 *
 * A window first fires when the watermark passes its end. If allowed lateness lets a late record
 * in after that, the window fires again with the updated value and lateFiring set. A sink that
 * stores results keyed by key and window start can just overwrite the earlier row.
 */
public record WindowResult<K, R>(K key, long windowStart, long windowEnd, R value, boolean lateFiring) {
}
