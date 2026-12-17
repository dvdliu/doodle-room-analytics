package com.ministream.stream.runtime;

import java.nio.file.Path;

/**
 * Settings for running a job.
 *
 * @param checkpointDir        where checkpoints are kept, or null to turn checkpointing off
 * @param checkpointIntervalMs how often to start a checkpoint
 * @param checkpointTimeoutMs  a checkpoint not finished by then is abandoned
 * @param maxRestarts          how many times to restart after a failure before giving up
 * @param restartDelayMs       wait between a failure and the restart
 * @param restoreOnStart       start from the latest checkpoint in checkpointDir if there is one
 */
public record JobConfig(
        int parallelism,
        int bufferCapacity,
        Path checkpointDir,
        long checkpointIntervalMs,
        long checkpointTimeoutMs,
        int maxRestarts,
        long restartDelayMs,
        boolean restoreOnStart) {

    public boolean checkpointing() {
        return checkpointDir != null;
    }
}
