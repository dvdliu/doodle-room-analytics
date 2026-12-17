package com.ministream.stream.connectors;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Reads values from memory, mostly for tests. Values can be split into named splits to act like
 * the partitions of a topic. They are read from the splits in turn, one value at a time.
 *
 * Bounded by default. A continuous source stays open after the last value, which is useful for
 * testing idle splits.
 */
public final class CollectionSource<T> implements Source<T> {

    private final Map<String, List<T>> splits;
    private final boolean continuous;
    private final int perPoll;
    private final long pauseMs;

    private CollectionSource(Map<String, List<T>> splits, boolean continuous, int perPoll, long pauseMs) {
        this.splits = splits;
        this.continuous = continuous;
        this.perPoll = perPoll;
        this.pauseMs = pauseMs;
    }

    public static <T> CollectionSource<T> of(List<T> values) {
        Map<String, List<T>> one = new LinkedHashMap<>();
        one.put("0", List.copyOf(values));
        return new CollectionSource<>(one, false, 100, 0);
    }

    public static <T> CollectionSource<T> ofSplits(Map<String, List<T>> splits) {
        return new CollectionSource<>(new LinkedHashMap<>(splits), false, 100, 0);
    }

    public CollectionSource<T> continuous() {
        return new CollectionSource<>(splits, true, perPoll, pauseMs);
    }

    /** Sends at most perPoll values per poll and then pauses, so a run takes a while. Handy for checkpoint tests. */
    public CollectionSource<T> throttled(int valuesPerPoll, long pauseMillis) {
        return new CollectionSource<>(splits, continuous, valuesPerPoll, pauseMillis);
    }

    @Override
    public int maxParallelism() {
        return splits.size();
    }

    @Override
    public SourceReader<T> createReader(int subtask, int parallelism) {
        List<String> mine = new ArrayList<>();
        int i = 0;
        for (String name : splits.keySet()) {
            if (i++ % parallelism == subtask) {
                mine.add(name);
            }
        }
        int[] position = new int[mine.size()];
        return new SourceReader<>() {
            int next;

            @Override
            public List<String> splits() {
                return mine;
            }

            @Override
            public java.io.Serializable snapshotState() {
                return position.clone();
            }

            @Override
            public void restoreState(java.io.Serializable state) {
                int[] saved = (int[]) state;
                System.arraycopy(saved, 0, position, 0, position.length);
            }

            @Override
            public boolean pollNext(ReaderOutput<T> output, long maxWaitMs) throws Exception {
                if (pauseMs > 0) {
                    Thread.sleep(pauseMs);
                }
                for (int emitted = 0; emitted < perPoll; ) {
                    boolean any = false;
                    for (int s = 0; s < mine.size() && emitted < perPoll; s++) {
                        int idx = (next + s) % mine.size();
                        List<T> values = splits.get(mine.get(idx));
                        if (position[idx] < values.size()) {
                            output.collect(values.get(position[idx]++), mine.get(idx));
                            emitted++;
                            any = true;
                        }
                    }
                    next++;
                    if (!any) {
                        if (continuous) {
                            Thread.sleep(maxWaitMs);
                            return true;
                        }
                        return false;
                    }
                }
                return true;
            }
        };
    }
}
