package com.ministream.stream;

/** Thrown when waiting on a job that failed. The cause is the first error any subtask hit. */
public class JobExecutionException extends Exception {
    public JobExecutionException(String message, Throwable cause) {
        super(message, cause);
    }
}
