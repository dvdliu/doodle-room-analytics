package com.ministream.loadgen;

import java.time.Duration;

/**
 * Runs the load generator from the command line.
 *
 * <pre>
 * java -cp doodle-analytics/target/doodle-analytics.jar com.ministream.loadgen.LoadGenMain --rate 500 --seconds 60
 * </pre>
 */
public final class LoadGenMain {

    private LoadGenMain() {
    }

    public static void main(String[] args) throws InterruptedException {
        LoadGenerator.Config d = LoadGenerator.Config.defaults("http://localhost:8090/v1/events");
        String gateway = d.gatewayUrl();
        double rate = d.eventsPerSecond();
        long seconds = d.duration().toSeconds();
        int rooms = d.concurrentRooms();
        double bots = d.botFraction();
        double bad = d.badFraction();
        double dup = d.duplicateFraction();
        double late = d.lateFraction();
        long maxLateMs = d.maxLateness().toMillis();
        int batch = d.batchSize();
        int senders = d.senders();
        long seed = d.seed();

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
            String v = args[++i];
            switch (flag) {
                case "--gateway" -> gateway = v;
                case "--rate" -> rate = Double.parseDouble(v);
                case "--seconds" -> seconds = Long.parseLong(v);
                case "--rooms" -> rooms = Integer.parseInt(v);
                case "--bot-fraction" -> bots = Double.parseDouble(v);
                case "--bad-fraction" -> bad = Double.parseDouble(v);
                case "--duplicate-fraction" -> dup = Double.parseDouble(v);
                case "--late-fraction" -> late = Double.parseDouble(v);
                case "--max-late-ms" -> maxLateMs = Long.parseLong(v);
                case "--batch-size" -> batch = Integer.parseInt(v);
                case "--senders" -> senders = Integer.parseInt(v);
                case "--seed" -> seed = Long.parseLong(v);
                default -> {
                    System.err.println("unknown flag " + flag);
                    usage();
                    System.exit(2);
                }
            }
        }

        LoadGenerator.Config config = new LoadGenerator.Config(gateway, rate, Duration.ofSeconds(seconds), rooms,
                bots, bad, dup, late, Duration.ofMillis(maxLateMs), batch, senders, seed);
        System.out.printf("sending %.0f events/s for %ds to %s from %d rooms (seed %d)%n",
                rate, seconds, gateway, rooms, seed);
        LoadGenerator.Report report = new LoadGenerator(config).run(System.out::println);
        System.out.println(report);
        if (report.lostEvents() > 0 || report.rejected() != report.badEvents()) {
            System.out.println("warning: some events were lost or rejected unexpectedly, check the gateway log");
        }
    }

    private static void usage() {
        System.out.println("""
                usage: java -cp doodle-analytics.jar com.ministream.loadgen.LoadGenMain [flags]
                  --gateway URL            ingest gateway (default http://localhost:8090/v1/events)
                  --rate N                 game events per second (default 200)
                  --seconds N              how long to run (default 30)
                  --rooms N                games running at once (default 20)
                  --bot-fraction F         chance a player is an AI (default 0.3)
                  --bad-fraction F         extra malformed events per game event (default 0.01)
                  --duplicate-fraction F   events sent twice with the same id (default 0.01)
                  --late-fraction F        events held back and sent out of order (default 0.02)
                  --max-late-ms N          longest hold for a late event (default 10000)
                  --batch-size N           events per POST (default 100)
                  --senders N              concurrent POSTs (default 4)
                  --seed N                 repeat an earlier run exactly (default random)""");
    }
}
