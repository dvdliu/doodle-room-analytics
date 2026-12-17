package com.ministream.stream.runtime;

import com.ministream.stream.functions.KeySelector;

/** Decides which downstream subtask a record goes to. */
public interface Partitioner {

    int select(StreamRecord<?> record, int targets) throws Exception;

    /** Always the subtask with the same index, for operators with equal parallelism. */
    static Partitioner forward(int ownIndex) {
        return (record, targets) -> ownIndex;
    }

    /** Round robin, starting at a different target for each upstream subtask to spread load. */
    static Partitioner rebalance(int ownIndex) {
        int[] next = {ownIndex};
        return (record, targets) -> {
            int t = Math.floorMod(next[0], targets);
            next[0]++;
            return t;
        };
    }

    /** Every record with the same key goes to the same subtask, so that subtask owns the key's state. */
    @SuppressWarnings({"unchecked", "rawtypes"})
    static Partitioner hash(KeySelector keySelector) {
        return (record, targets) -> subtaskForKey(keySelector.getKey(record.value()), targets);
    }

    static int subtaskForKey(Object key, int targets) {
        int h = key == null ? 0 : key.hashCode();
        // Mix the bits so keys with similar hash codes, like small integers, still spread out.
        h ^= h >>> 16;
        h *= 0x85ebca6b;
        h ^= h >>> 13;
        return Math.floorMod(h, targets);
    }
}
