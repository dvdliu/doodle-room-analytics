package com.ministream.stream.connectors;

/** Where a job's records come from. Each parallel source subtask gets its own reader. */
public interface Source<T> {

    /** The most subtasks that can usefully read in parallel, like a topic's partition count, or -1 for no limit. */
    default int maxParallelism() throws Exception {
        return -1;
    }

    SourceReader<T> createReader(int subtask, int parallelism) throws Exception;
}
