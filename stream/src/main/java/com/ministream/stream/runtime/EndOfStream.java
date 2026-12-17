package com.ministream.stream.runtime;

/** Sent once by a subtask when its input is finished, after a final MAX watermark. */
public record EndOfStream() implements StreamElement {
    public static final EndOfStream INSTANCE = new EndOfStream();
}
