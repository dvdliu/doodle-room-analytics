package com.ministream.stream.runtime;

/** Gets called back when an event-time timer fires. */
public interface Triggerable<K, N> {
    void onEventTime(long time, K key, N namespace) throws Exception;
}
