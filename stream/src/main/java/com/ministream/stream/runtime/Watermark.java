package com.ministream.stream.runtime;

/**
 * A promise that no more records with an event time at or before this time will come on this
 * channel. Records that break the promise anyway are late.
 */
public record Watermark(long time) implements StreamElement {
    public static final Watermark MAX = new Watermark(Long.MAX_VALUE);
}
