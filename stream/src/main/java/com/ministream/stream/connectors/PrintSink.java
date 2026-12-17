package com.ministream.stream.connectors;

/** Prints every record, prefixed with the sink subtask's number. */
public final class PrintSink<T> implements Sink<T> {

    private final String prefix;

    public PrintSink(String prefix) {
        this.prefix = prefix;
    }

    @Override
    public SinkWriter<T> createWriter(int subtask, int parallelism) {
        String label = parallelism > 1 ? prefix + " " + (subtask + 1) + "> " : prefix + "> ";
        return (value, timestamp) -> System.out.println(label + value);
    }
}
