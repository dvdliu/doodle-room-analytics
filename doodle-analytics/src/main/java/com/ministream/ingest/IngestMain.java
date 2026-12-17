package com.ministream.ingest;

import java.io.IOException;
import java.time.Clock;

/**
 * Starts the ingest gateway from the command line.
 *
 * <pre>
 * java -cp target/mini-stream.jar com.ministream.ingest.IngestMain --port 8090 --broker localhost:9092
 * </pre>
 */
public final class IngestMain {

    private IngestMain() {
    }

    public static void main(String[] args) throws IOException, InterruptedException {
        int port = 8090;
        String broker = "localhost:9092";
        int rawPartitions = 4;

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
                case "--broker" -> broker = value;
                case "--raw-partitions" -> rawPartitions = Integer.parseInt(value);
                default -> {
                    System.err.println("unknown flag " + flag);
                    usage();
                    System.exit(2);
                }
            }
        }

        IngestGateway.Config defaults = IngestGateway.Config.defaults(broker);
        IngestGateway.Config config = new IngestGateway.Config(port, broker, defaults.rawTopic(), rawPartitions,
                defaults.deadLetterTopic(), defaults.maxBodyBytes(), defaults.maxEventsPerBatch(), defaults.produceTimeout());
        IngestGateway gateway = IngestGateway.start(config, Clock.systemUTC());
        System.out.println("ingest gateway listening on http://localhost:" + gateway.port() + "/v1/events, broker " + broker);

        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            try {
                gateway.close();
                System.out.println("ingest gateway stopped");
            } catch (IOException e) {
                System.err.println("error during shutdown: " + e);
            }
        }));
        // The HTTP threads are daemons, so keep the main thread alive until Ctrl+C.
        Thread.currentThread().join();
    }

    private static void usage() {
        System.out.println("""
                usage: java -cp mini-stream.jar com.ministream.ingest.IngestMain [flags]
                  --port N             HTTP port (default 8090)
                  --broker HOST:PORT   broker address (default localhost:9092)
                  --raw-partitions N   partitions for raw-events if it is created (default 4)""");
    }
}
