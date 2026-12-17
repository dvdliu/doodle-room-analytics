package com.ministream.stream.runtime;

/** Carries an InterruptedException out of methods that cannot declare it, like Collector.collect. */
final class TaskInterrupted extends RuntimeException {
    TaskInterrupted(InterruptedException cause) {
        super(cause);
    }
}
