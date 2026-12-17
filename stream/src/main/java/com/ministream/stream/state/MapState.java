package com.ministream.stream.state;

import java.util.Map;

/** A map per key. With a time to live, each entry expires on its own. */
public interface MapState<UK, UV> {

    UV get(UK key);

    void put(UK key, UV value);

    void remove(UK key);

    boolean contains(UK key);

    /** A copy of the current key's live entries. */
    Map<UK, UV> entries();

    boolean isEmpty();

    void clear();
}
