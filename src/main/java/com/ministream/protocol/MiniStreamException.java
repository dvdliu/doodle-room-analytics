package com.ministream.protocol;

/** An error the broker sent back for a request. */
public class MiniStreamException extends RuntimeException {

    private final ErrorCode code;

    public MiniStreamException(ErrorCode code, String message) {
        super(code + ": " + message);
        this.code = code;
    }

    public ErrorCode code() {
        return code;
    }

    /** Throws if the code is not NONE. */
    public static void check(short code, String context) {
        ErrorCode error = ErrorCode.fromCode(code);
        if (error != ErrorCode.NONE) {
            throw new MiniStreamException(error, context);
        }
    }
}
