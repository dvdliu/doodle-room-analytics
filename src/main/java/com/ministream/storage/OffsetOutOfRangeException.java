package com.ministream.storage;

/** Thrown when a read asks for an offset that was deleted or has not been written yet. */
public class OffsetOutOfRangeException extends RuntimeException {
    public OffsetOutOfRangeException(String message) {
        super(message);
    }
}
