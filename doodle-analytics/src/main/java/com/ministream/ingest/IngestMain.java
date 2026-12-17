package com.ministream.ingest;

import java.io.IOException;
import java.nio.file.Path;
import java.time.Clock;

/**
 * Starts the ingest gateway from the command line.
 *
 * <pre>
 * java -jar doodle-analytics/target/doodle-analytics.jar --port 8090 --broker localhost:9092
 * </pre>
 *
 * Without --schema it accepts the Doodle Room and AI player events bundled in
 * doodle-event-schema.json.
 */
public final class IngestMain {

    private IngestMain() {
    }

    public static void main(String[] args) throws IOException, InterruptedException {
        int port = 8090;
        String broker = "localhost:9092";
        int rawPartitions = 4;
        Path schemaPath = null;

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
                case "--schema" -> schemaPath = Path.of(value);
                default -> {
                    System.err.println("unknown flag " + flag);
                    usage();
                    System.exit(2);
                }
            }
        }

        EventSchema schema = schemaPath == null ? EventSchema.doodle() : EventSchema.load(schemaPath);
        IngestGateway.Config config = IngestGateway.Config.defaults(broker, schema)
                .withPort(port)
                .withRawPartitions(rawPartitions);
        IngestGateway gateway = IngestGateway.start(config, Clock.systemUTC());
        System.out.println("ingest gateway listening on http://localhost:" + gateway.port() + "/v1/events, broker "
                + broker + ", sources " + schema.typesBySource().keySet());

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
                usage: java -jar doodle-analytics.jar [flags]
                  --port N             HTTP port (default 8090)
                  --broker HOST:PORT   broker address (default localhost:9092)
                  --raw-partitions N   partitions for raw-events if it is created (default 4)
                  --schema PATH        JSON file of accepted sources and event types
                                       (default the bundled Doodle Room and AI player schema)""");
    }
}
