package com.ministream.stream.connectors;

import java.util.List;

/**
 * Reads one subtask's share of a source. A split is an independent part of the input, like a
 * topic partition. Watermarks are tracked per split, since each one is in order on its own but
 * splits can be far apart in time.
 */
public interface SourceReader<T> extends AutoCloseable {

    /** The splits this reader owns. */
    List<String> splits();

    /**
     * Sends whatever records are ready to the output, waiting at most maxWaitMs for some to
     * arrive. Returns false once a bounded input is finished, and true otherwise.
     */
    boolean pollNext(ReaderOutput<T> output, long maxWaitMs) throws Exception;

    @Override
    default void close() throws Exception {
    }
}
