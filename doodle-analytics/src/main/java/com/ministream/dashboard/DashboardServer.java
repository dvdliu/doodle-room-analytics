package com.ministream.dashboard;

import com.google.gson.JsonObject;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;

import java.io.Closeable;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;

/**
 * Serves the dashboard page and the JSON it polls.
 *
 * <pre>
 * java -cp doodle-analytics.jar com.ministream.dashboard.DashboardServer --sqlite analytics.db --port 8095
 * java -cp doodle-analytics.jar com.ministream.dashboard.DashboardServer --sqlite analytics.db --snapshot dashboard.json
 * </pre>
 *
 * With --snapshot it writes the JSON once and exits, which gives a static copy for a page to show
 * when nothing is running.
 */
public final class DashboardServer implements Closeable {

    private final HttpServer server;
    private final DashboardData data;

    private DashboardServer(HttpServer server, DashboardData data) {
        this.server = server;
        this.data = data;
    }

    public static DashboardServer start(int port, DashboardData data) throws IOException {
        HttpServer http = HttpServer.create(new InetSocketAddress(port), 0);
        DashboardServer s = new DashboardServer(http, data);
        http.createContext("/api/dashboard", s::api);
        http.createContext("/", s::page);
        http.start();
        return s;
    }

    public int port() {
        return server.getAddress().getPort();
    }

    private void api(HttpExchange ex) throws IOException {
        try {
            respond(ex, 200, "application/json", data.load().toString().getBytes(StandardCharsets.UTF_8));
        } catch (Exception e) {
            JsonObject err = new JsonObject();
            err.addProperty("status", "error");
            err.addProperty("message", String.valueOf(e.getMessage()));
            respond(ex, 500, "application/json", err.toString().getBytes(StandardCharsets.UTF_8));
        }
    }

    private void page(HttpExchange ex) throws IOException {
        if (!ex.getRequestURI().getPath().equals("/")) {
            respond(ex, 404, "text/plain", "not found".getBytes(StandardCharsets.UTF_8));
            return;
        }
        try (InputStream in = DashboardServer.class.getResourceAsStream("/dashboard/index.html")) {
            respond(ex, 200, "text/html; charset=utf-8", in.readAllBytes());
        }
    }

    private static void respond(HttpExchange ex, int status, String type, byte[] body) throws IOException {
        ex.getResponseHeaders().set("Content-Type", type);
        ex.getResponseHeaders().set("Cache-Control", "no-store");
        ex.sendResponseHeaders(status, body.length);
        try (OutputStream out = ex.getResponseBody()) {
            out.write(body);
        }
    }

    @Override
    public void close() {
        server.stop(0);
    }

    public static void main(String[] args) throws Exception {
        Path db = null;
        int port = 8095;
        int minTurns = 5;
        Path snapshot = null;
        for (int i = 0; i < args.length; i++) {
            switch (args[i]) {
                case "--sqlite" -> db = Path.of(args[++i]);
                case "--port" -> port = Integer.parseInt(args[++i]);
                case "--min-turns" -> minTurns = Integer.parseInt(args[++i]);
                case "--snapshot" -> snapshot = Path.of(args[++i]);
                default -> {
                    db = null;
                    i = args.length; // an unknown flag, so stop and print the usage
                }
            }
        }
        if (db == null) {
            System.err.println("usage: DashboardServer --sqlite PATH [--port N] [--min-turns N] [--snapshot OUT.json]");
            System.exit(2);
        }
        DashboardData data = new DashboardData(db, minTurns);
        if (snapshot != null) {
            Files.writeString(snapshot, data.load().toString());
            System.out.println("wrote " + snapshot);
            return;
        }
        DashboardServer server = start(port, data);
        System.out.println("dashboard on http://localhost:" + server.port() + "/ reading " + db.toAbsolutePath());
        Thread.currentThread().join();
    }
}
