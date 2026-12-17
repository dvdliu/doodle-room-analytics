package com.ministream.broker;

/**
 * Wakes up long polling fetches when any partition gets new data.
 *
 * A fetch reads the version, tries to read records, and if it found nothing waits for the
 * version to change. Reading the version before the read means an append that happens in
 * between is never missed. Every append wakes every waiting fetch, even ones on other
 * partitions. They just check again and go back to sleep. That is simpler than tracking waiters
 * per partition and fast enough for one broker.
 */
final class AppendNotifier {

    private long version;

    synchronized long version() {
        return version;
    }

    synchronized void signal() {
        version++;
        notifyAll();
    }

    /** Waits until the version moves past seen or the deadline passes. Returns false on timeout. */
    synchronized boolean awaitChange(long seen, long deadlineNanos) throws InterruptedException {
        while (version == seen) {
            long remainingMs = (deadlineNanos - System.nanoTime()) / 1_000_000;
            if (remainingMs <= 0) {
                return false;
            }
            wait(remainingMs);
        }
        return true;
    }
}
