package com.ministream.dashboard;

import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.Statement;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class DashboardServerTest {

    @TempDir
    Path dir;

    private final HttpClient http = HttpClient.newHttpClient();

    private HttpResponse<String> get(DashboardServer s, String path) throws Exception {
        return http.send(HttpRequest.newBuilder(URI.create("http://localhost:" + s.port() + path)).build(),
                HttpResponse.BodyHandlers.ofString());
    }

    /** A small database with the analytics job's real tables and a few rows in each. */
    private Path database() throws Exception {
        Path db = dir.resolve("analytics.db");
        com.ministream.jobs.TestTables.create(db.toString());
        try (Connection c = DriverManager.getConnection("jdbc:sqlite:" + db); Statement st = c.createStatement()) {
            st.execute("INSERT INTO word_stats VALUES ('tree', 0, 10000, 10, 30, 28, 0.93, 40, 0)");
            st.execute("INSERT INTO word_stats VALUES ('gravity', 0, 10000, 6, 20, 8, 0.4, 70, 0)");
            st.execute("INSERT INTO word_stats VALUES ('gravity', 10000, 20000, 4, 10, 4, 0.4, 70, 0)");
            st.execute("INSERT INTO word_stats VALUES ('rare', 0, 10000, 2, 5, 0, 0, 80, 0)"); // too few turns to rank
            st.execute("INSERT INTO guessing_stats VALUES ('ai', 0, 10000, 100, 30, 5, 0.3, 20)");
            st.execute("INSERT INTO guessing_stats VALUES ('human', 0, 10000, 100, 40, 5, 0.4, 30)");
            st.execute("INSERT INTO drawing_stats VALUES ('ai', 0, 10000, 10, 30, 25, 0.83, 6, 5.5, 40)");
            st.execute("INSERT INTO drawing_stats VALUES ('human', 0, 10000, 10, 30, 21, 0.7, 4, 7, 50)");
            st.execute("INSERT INTO active_rooms VALUES (0, 30000, 12, 40, 15, 900)");
            st.execute("INSERT INTO active_rooms VALUES (10000, 40000, 14, 44, 16, 950)");
            st.execute("INSERT INTO ai_guess_quality VALUES ('gravity', 0, 10000, 10, 1, 0.1, 6)");
            st.execute("INSERT INTO ai_stats VALUES (0, 10000, 50, 15, 0.3, 1200, 2700, 60000, 200, 4013.3)");
        }
        return db;
    }

    @Test
    void waitsWithoutCreatingTheDatabase() throws Exception {
        Path db = dir.resolve("not-yet.db");
        try (DashboardServer s = DashboardServer.start(0, new DashboardData(db, 5))) {
            JsonObject body = JsonParser.parseString(get(s, "/api/dashboard").body()).getAsJsonObject();
            assertEquals("waiting", body.get("status").getAsString());
        }
        assertFalse(Files.exists(db), "the dashboard must never create the database itself");
    }

    @Test
    void servesTheDashboardData() throws Exception {
        try (DashboardServer s = DashboardServer.start(0, new DashboardData(database(), 5))) {
            JsonObject d = JsonParser.parseString(get(s, "/api/dashboard").body()).getAsJsonObject();
            assertEquals("ok", d.get("status").getAsString());
            assertEquals(40000, d.get("updatedAt").getAsLong());
            assertEquals(2, d.getAsJsonArray("activity").size());
            assertEquals(14, d.getAsJsonArray("activity").get(1).getAsJsonObject().get("rooms").getAsInt());
            assertEquals("gravity", d.getAsJsonArray("hardestWords").get(0).getAsJsonObject().get("word").getAsString());
            assertEquals(10, d.getAsJsonArray("hardestWords").get(0).getAsJsonObject().get("turns").getAsInt(), "summed over windows");
            assertEquals(2, d.getAsJsonArray("easiestWords").size(), "a word drawn fewer than 5 times is left out");
            assertEquals(0.3, d.getAsJsonArray("guessing").get(0).getAsJsonObject().get("correct_rate").getAsDouble(), 1e-9);
            JsonObject miss = d.getAsJsonArray("aiMisses").get(0).getAsJsonObject();
            assertEquals("gravity", miss.get("word").getAsString());
            assertEquals(0.3, miss.get("gap").getAsDouble(), 1e-9);
            assertEquals(2700, d.getAsJsonObject("ai").get("p95_latency_ms").getAsInt());

            HttpResponse<String> page = get(s, "/");
            assertEquals(200, page.statusCode());
            assertTrue(page.body().contains("Doodle Room analytics"));
            assertEquals(404, get(s, "/nope").statusCode());
        }
    }

    @Test
    void writesASnapshot() throws Exception {
        Path db = database();
        Path out = dir.resolve("snapshot.json");
        DashboardServer.main(new String[]{"--sqlite", db.toString(), "--snapshot", out.toString()});
        assertEquals("ok", JsonParser.parseString(Files.readString(out)).getAsJsonObject().get("status").getAsString());
    }
}
