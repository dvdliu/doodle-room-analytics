package com.ministream.protocol;

/** The request types the broker understands. See DESIGN.md for each body layout. */
public enum ApiKey {
    CREATE_TOPIC(1),
    METADATA(2),
    PRODUCE(3),
    FETCH(4),
    LIST_OFFSETS(5),
    COMMIT_OFFSET(6),
    FETCH_OFFSET(7);

    public final short id;

    ApiKey(int id) {
        this.id = (short) id;
    }

    /** The matching key, or null for an id the broker does not know. */
    public static ApiKey fromId(short id) {
        for (ApiKey k : values()) {
            if (k.id == id) {
                return k;
            }
        }
        return null;
    }
}
