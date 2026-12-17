package com.ministream.stream.runtime;

/**
 * Everything that flows between subtasks. Records carry data, and the rest are control messages
 * that travel in the same queues so they stay in order with the records around them.
 */
public sealed interface StreamElement permits StreamRecord, Watermark, StreamStatus, EndOfStream, CheckpointBarrier {
}
