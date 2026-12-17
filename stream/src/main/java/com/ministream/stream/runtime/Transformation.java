package com.ministream.stream.runtime;

import com.ministream.stream.WatermarkStrategy;
import com.ministream.stream.connectors.Source;
import com.ministream.stream.functions.KeySelector;

import java.util.ArrayList;
import java.util.List;
import java.util.function.Supplier;

/**
 * One node of the logical job graph, before it is split into parallel subtasks. Built by the
 * DataStream API and turned into running tasks by {@link JobRunner}.
 */
public final class Transformation {

    /** How records travel from an upstream operator's subtasks to this one's. */
    public enum Exchange { FORWARD, REBALANCE, HASH }

    /** One input edge. tag is the upstream side output to read, or null for its main output. */
    public record Input(Transformation upstream, Object tag, Exchange exchange, KeySelector<?, ?> key) {
    }

    public final int id;
    public String name;
    public int parallelism = -1;
    public final Source<?> source;
    public final WatermarkStrategy<?> watermarks;
    public final Supplier<StreamOperator<?>> operatorFactory;
    public final List<Input> inputs = new ArrayList<>();

    private Transformation(int id, String name, Source<?> source, WatermarkStrategy<?> watermarks,
                           Supplier<StreamOperator<?>> operatorFactory) {
        this.id = id;
        this.name = name;
        this.source = source;
        this.watermarks = watermarks;
        this.operatorFactory = operatorFactory;
    }

    public static Transformation source(int id, String name, Source<?> source, WatermarkStrategy<?> watermarks) {
        return new Transformation(id, name, source, watermarks, null);
    }

    public static Transformation operator(int id, String name, Supplier<StreamOperator<?>> factory, Input... inputs) {
        Transformation t = new Transformation(id, name, null, null, factory);
        t.inputs.addAll(List.of(inputs));
        return t;
    }

    public boolean isSource() {
        return source != null;
    }

    @Override
    public String toString() {
        return name + "#" + id;
    }
}
