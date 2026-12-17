package com.ministream.stream.runtime;

/**
 * Marks the cut for checkpoint id in a stream. Records before the barrier are part of the
 * checkpoint and records after it are not. Sources inject barriers and every subtask passes them
 * on once it has saved its state.
 */
public record CheckpointBarrier(long id) implements StreamElement {
}
