package com.ministream.stream.runtime;

import java.util.HashSet;
import java.util.Objects;
import java.util.PriorityQueue;
import java.util.Set;

/**
 * Event-time timers for one operator subtask. A timer is a time, a key, and a namespace, such as
 * a window. Registering the same timer twice keeps one. When the watermark passes a timer's time,
 * the timer fires, in time order.
 */
public final class TimerService<K, N> {

    /** One timer. Serializable so timers can be part of a checkpoint. */
    public record Timer<K, N>(long time, K key, N namespace) implements java.io.Serializable {
    }

    private final PriorityQueue<Timer<K, N>> queue = new PriorityQueue<>((a, b) -> Long.compare(a.time(), b.time()));
    private final Set<Timer<K, N>> registered = new HashSet<>();
    private final Triggerable<K, N> target;

    public TimerService(Triggerable<K, N> target) {
        this.target = target;
    }

    public void register(long time, K key, N namespace) {
        Timer<K, N> t = new Timer<>(time, key, namespace);
        if (registered.add(t)) {
            queue.add(t);
        }
    }

    public void delete(long time, K key, N namespace) {
        Timer<K, N> t = new Timer<>(time, key, namespace);
        if (registered.remove(t)) {
            queue.remove(t);
        }
    }

    /** Fires every timer at or before the watermark, including ones registered while firing. */
    public void advanceTo(long watermark) throws Exception {
        while (!queue.isEmpty() && queue.peek().time() <= watermark) {
            Timer<K, N> t = queue.poll();
            registered.remove(t);
            target.onEventTime(t.time(), t.key(), t.namespace());
        }
    }

    /** Every pending timer, for a checkpoint. */
    public java.util.ArrayList<Timer<K, N>> snapshot() {
        return new java.util.ArrayList<>(queue);
    }

    /** Puts back timers saved by snapshot. */
    public void restore(java.util.List<Timer<K, N>> saved) {
        for (Timer<K, N> t : saved) {
            register(t.time(), t.key(), t.namespace());
        }
    }

    public int size() {
        return queue.size();
    }

    @Override
    public String toString() {
        return "TimerService(" + queue.size() + " timers, next " + (queue.isEmpty() ? "none" : Objects.toString(queue.peek().time())) + ")";
    }
}
