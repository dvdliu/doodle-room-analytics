package com.ministream.stream.runtime;

/**
 * Marks a channel idle or active. An idle channel has no data for now, so it is left out of the
 * watermark minimum. Otherwise one quiet partition would hold every window open forever.
 */
public record StreamStatus(boolean idle) implements StreamElement {
    public static final StreamStatus IDLE = new StreamStatus(true);
    public static final StreamStatus ACTIVE = new StreamStatus(false);
}
