package com.ministream.stream.state;

import java.io.Serializable;
import java.time.Duration;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.Map;
import java.util.Set;
import java.util.function.LongSupplier;

/**
 * Holds every keyed state of one operator subtask, in memory.
 *
 * Each named state is a map from key to value. A state handle has no key of its own. It always
 * works on the current key, which the operator sets before calling the user function, so a
 * function reads and writes the state of the record it is looking at.
 *
 * Time to live works like Flink's default. It is measured in wall clock time and starts again
 * whenever a value is written. An expired value reads as missing straight away and is deleted
 * by the next cleanup sweep or the next read. The whole backend goes into checkpoints, expiry
 * times included, so a value that expires before a restore stays expired after it.
 */
public final class KeyedStateBackend<K> {

    private static final long NEVER = Long.MAX_VALUE;

    /** A stored value and when it expires. */
    private record Entry(Object value, long expiresAt) implements Serializable {
    }

    /** Everything a checkpoint needs. */
    private record Snapshot<K>(HashMap<String, HashMap<K, Entry>> values,
                               HashMap<String, HashMap<K, HashMap<Object, Entry>>> maps) implements Serializable {
    }

    private HashMap<String, HashMap<K, Entry>> values = new HashMap<>();
    private HashMap<String, HashMap<K, HashMap<Object, Entry>>> maps = new HashMap<>();
    private final LongSupplier clock;
    private K currentKey;

    public KeyedStateBackend(LongSupplier clock) {
        this.clock = clock;
    }

    public void setCurrentKey(K key) {
        this.currentKey = key;
    }

    public K currentKey() {
        return currentKey;
    }

    private long expiry(long ttlMs) {
        return ttlMs > 0 ? clock.getAsLong() + ttlMs : NEVER;
    }

    private boolean expired(Entry e) {
        return e.expiresAt() != NEVER && e.expiresAt() <= clock.getAsLong();
    }

    @SuppressWarnings("unchecked")
    public <T> ValueState<T> valueState(String name, Duration ttl) {
        long ttlMs = ttl == null ? 0 : ttl.toMillis();
        values.putIfAbsent(name, new HashMap<>());
        return new ValueState<>() {
            private HashMap<K, Entry> table() {
                return values.computeIfAbsent(name, k -> new HashMap<>());
            }

            public T value() {
                Entry e = table().get(currentKey);
                if (e == null) {
                    return null;
                }
                if (expired(e)) {
                    table().remove(currentKey);
                    return null;
                }
                return (T) e.value();
            }

            public void update(T value) {
                if (value == null) {
                    clear();
                } else {
                    table().put(currentKey, new Entry(value, expiry(ttlMs)));
                }
            }

            public void clear() {
                table().remove(currentKey);
            }
        };
    }

    @SuppressWarnings("unchecked")
    public <UK, UV> MapState<UK, UV> mapState(String name, Duration ttl) {
        long ttlMs = ttl == null ? 0 : ttl.toMillis();
        maps.putIfAbsent(name, new HashMap<>());
        return new MapState<>() {
            private HashMap<Object, Entry> current(boolean create) {
                HashMap<K, HashMap<Object, Entry>> table = maps.computeIfAbsent(name, k -> new HashMap<>());
                return create ? table.computeIfAbsent(currentKey, k -> new HashMap<>()) : table.get(currentKey);
            }

            public UV get(UK key) {
                HashMap<Object, Entry> m = current(false);
                Entry e = m == null ? null : m.get(key);
                if (e == null) {
                    return null;
                }
                if (expired(e)) {
                    remove(key);
                    return null;
                }
                return (UV) e.value();
            }

            public void put(UK key, UV value) {
                current(true).put(key, new Entry(value, expiry(ttlMs)));
            }

            public void remove(UK key) {
                HashMap<Object, Entry> m = current(false);
                if (m != null) {
                    m.remove(key);
                    if (m.isEmpty()) {
                        maps.get(name).remove(currentKey);
                    }
                }
            }

            public boolean contains(UK key) {
                return get(key) != null;
            }

            public Map<UK, UV> entries() {
                Map<UK, UV> out = new HashMap<>();
                HashMap<Object, Entry> m = current(false);
                if (m != null) {
                    m.forEach((k, e) -> {
                        if (!expired(e)) {
                            out.put((UK) k, (UV) e.value());
                        }
                    });
                }
                return out;
            }

            public boolean isEmpty() {
                return entries().isEmpty();
            }

            public void clear() {
                maps.get(name).remove(currentKey);
            }
        };
    }

    /** Deletes every expired value and map entry. Returns how many were deleted. */
    public int cleanupExpired() {
        int removed = 0;
        for (HashMap<K, Entry> table : values.values()) {
            for (Iterator<Entry> it = table.values().iterator(); it.hasNext(); ) {
                if (expired(it.next())) {
                    it.remove();
                    removed++;
                }
            }
        }
        for (HashMap<K, HashMap<Object, Entry>> table : maps.values()) {
            for (Iterator<HashMap<Object, Entry>> outer = table.values().iterator(); outer.hasNext(); ) {
                HashMap<Object, Entry> m = outer.next();
                for (Iterator<Entry> it = m.values().iterator(); it.hasNext(); ) {
                    if (expired(it.next())) {
                        it.remove();
                        removed++;
                    }
                }
                if (m.isEmpty()) {
                    outer.remove();
                }
            }
        }
        return removed;
    }

    /** Number of distinct keys holding any state. */
    public int keyCount() {
        Set<K> keys = new HashSet<>();
        values.values().forEach(t -> keys.addAll(t.keySet()));
        maps.values().forEach(t -> keys.addAll(t.keySet()));
        return keys.size();
    }

    public Serializable snapshot() {
        return new Snapshot<>(values, maps);
    }

    @SuppressWarnings("unchecked")
    public void restore(Object saved) {
        Snapshot<K> s = (Snapshot<K>) saved;
        values = s.values();
        maps = s.maps();
    }
}
