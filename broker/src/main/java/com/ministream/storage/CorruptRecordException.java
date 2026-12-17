package com.ministream.storage;

/** Thrown when bytes on disk or on the wire do not decode into a valid record. */
public class CorruptRecordException extends RuntimeException {
    public CorruptRecordException(String message) {
        super(message);
    }
}
