package com.ministream.stream.functions;

/**
 * Picks the key a record is grouped by. Equal keys must have equal hash codes, since the hash
 * decides which parallel subtask owns the key.
 */
@FunctionalInterface
public interface KeySelector<T, K> {
    K getKey(T value) throws Exception;
}
