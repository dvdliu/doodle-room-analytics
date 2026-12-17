package com.ministream.protocol;

/** Error codes sent back in responses. Zero means success. */
public enum ErrorCode {
    NONE(0),
    UNKNOWN_TOPIC_OR_PARTITION(1),
    OFFSET_OUT_OF_RANGE(2),
    TOPIC_ALREADY_EXISTS(3),
    INVALID_REQUEST(4),
    STORAGE_ERROR(5),
    INVALID_TOPIC(6),
    UNKNOWN(99);

    public final short code;

    ErrorCode(int code) {
        this.code = (short) code;
    }

    public static ErrorCode fromCode(short code) {
        for (ErrorCode e : values()) {
            if (e.code == code) {
                return e;
            }
        }
        return UNKNOWN;
    }
}
