package com.ministream.broker;

import com.ministream.storage.LogConfig;

import java.io.IOException;
import java.nio.file.Path;

/**
 * Starts a broker from the command line.
 *
 * <pre>
 * java -jar target/mini-stream.jar --port 9092 --data-dir ./data
 * </pre>
 *
 * Other flags are --segment-bytes, --retention-bytes, --retention-ms, --flush-interval-ms,
 * and --flush-every (fsync after this many records).
 */
public final class BrokerMain {

    private BrokerMain() {
    }

    public static void main(String[] args) throws IOException, InterruptedException {
        BrokerConfig base = BrokerConfig.defaults(Path.of("data"));
        LogConfig log = base.log();
        int port = base.port();
        Path dataDir = base.dataDir();
        long flushIntervalMs = base.flushIntervalMs();
        long retentionCheckMs = base.retentionCheckIntervalMs();
        int segmentBytes = log.segmentBytes();
        long retentionBytes = log.retentionBytes();
        long retentionMs = log.retentionMs();
        int flushEvery = log.flushIntervalMessages();

        for (int i = 0; i < args.length; i++) {
            String flag = args[i];
            if (flag.equals("--help") || flag.equals("-h")) {
                usage();
                return;
            }
            if (i + 1 >= args.length) {
                System.err.println("missing value for " + flag);
                usage();
                System.exit(2);
            }
            String value = args[++i];
            switch (flag) {
                case "--port" -> port = Integer.parseInt(value);
                case "--data-dir" -> dataDir = Path.of(value);
                case "--segment-bytes" -> segmentBytes = Integer.parseInt(value);
                case "--retention-bytes" -> retentionBytes = Long.parseLong(value);
                case "--retention-ms" -> retentionMs = Long.parseLong(value);
                case "--flush-interval-ms" -> flushIntervalMs = Long.parseLong(value);
                case "--flush-every" -> flushEvery = Integer.parseInt(value);
                default -> {
                    System.err.println("unknown flag " + flag);
                    usage();
                    System.exit(2);
                }
            }
        }

        LogConfig logConfig = new LogConfig(segmentBytes, log.indexIntervalBytes(), retentionBytes, retentionMs, flushEvery);
        BrokerConfig config = new BrokerConfig(port, dataDir, logConfig, flushIntervalMs, retentionCheckMs);
        Broker broker = Broker.open(config);
        BrokerServer server = BrokerServer.start(broker, config.port());
        System.out.println("mini-stream broker listening on port " + server.port() + ", data in " + dataDir.toAbsolutePath());

        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            try {
                server.close();
                broker.close();
                System.out.println("broker stopped cleanly");
            } catch (IOException e) {
                System.err.println("error during shutdown: " + e);
            }
        }));
        // The server threads are daemons, so keep the main thread alive until Ctrl+C.
        Thread.currentThread().join();
    }

    private static void usage() {
        System.out.println("""
                usage: java -jar mini-stream.jar [flags]
                  --port N               TCP port (default 9092)
                  --data-dir PATH        where partition logs live (default ./data)
                  --segment-bytes N      segment size before rolling (default 64 MB)
                  --retention-bytes N    max bytes per partition, -1 for no limit (default -1)
                  --retention-ms N       max segment age, -1 for no limit (default -1)
                  --flush-interval-ms N  fsync timer (default 1000)
                  --flush-every N        also fsync after N records, 0 to rely on the timer (default 0)""");
    }
}
