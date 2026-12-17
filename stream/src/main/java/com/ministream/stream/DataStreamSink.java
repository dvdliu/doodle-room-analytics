package com.ministream.stream;

import com.ministream.stream.runtime.Transformation;

/** The end of a stream, returned by sinkTo so the sink's parallelism and name can be set. */
public final class DataStreamSink<T> {

    private final Transformation transformation;

    DataStreamSink(Transformation transformation) {
        this.transformation = transformation;
    }

    public DataStreamSink<T> setParallelism(int n) {
        transformation.parallelism = n;
        return this;
    }

    public DataStreamSink<T> name(String name) {
        transformation.name = name;
        return this;
    }
}
