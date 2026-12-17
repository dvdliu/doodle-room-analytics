package com.ministream.broker;

import com.ministream.storage.LogConfig;

import java.nio.file.Path;

/**
 * Broker settings.
 *
 * @param port                     TCP port to listen on, or 0 to pick a free one
 * @param dataDir                  where partition directories live
 * @param log                      default settings for each partition log
 * @param flushIntervalMs          how often to fsync every partition
 * @param retentionCheckIntervalMs how often to delete old segments
 */
public record BrokerConfig(int port, Path dataDir, LogConfig log, long flushIntervalMs, long retentionCheckIntervalMs) {

    public static BrokerConfig defaults(Path dataDir) {
        return new BrokerConfig(9092, dataDir, LogConfig.defaults(), 1000, 60_000);
    }

    public BrokerConfig withPort(int newPort) {
        return new BrokerConfig(newPort, dataDir, log, flushIntervalMs, retentionCheckIntervalMs);
    }

    public BrokerConfig withLog(LogConfig newLog) {
        return new BrokerConfig(port, dataDir, newLog, flushIntervalMs, retentionCheckIntervalMs);
    }
}
