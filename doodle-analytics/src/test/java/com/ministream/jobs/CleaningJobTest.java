package com.ministream.jobs;

import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import com.ministream.stream.StreamEnvironment;
import com.ministream.stream.WatermarkStrategy;
import com.ministream.stream.connectors.CollectSink;
import com.ministream.stream.connectors.CollectionSource;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** The cleaning steps on handmade events, run through the real engine with in-memory sources and sinks. */
class CleaningJobTest {

    private static GameEvent event(String id, String source, String type, String room, String payloadJson) {
        JsonObject p = JsonParser.parseString(payloadJson).getAsJsonObject();
        return new GameEvent(id, source, type, room, 1_000_000, 1_000_250, p);
    }

    private static final String TURN = "\"gameId\":\"g1\",\"turnId\":\"t1\"";

    private record Run(List<GameEvent> game, List<GameEvent> strokes, List<GameEvent> ai, List<CleaningJob.Rejected> rejected) {
    }

    private static Run run(List<GameEvent> input) throws Exception {
        StreamEnvironment env = StreamEnvironment.create().setParallelism(2);
        CleaningJob.Outputs out = CleaningJob.clean(env.fromSource(CollectionSource.of(input),
                WatermarkStrategy.<GameEvent>forMonotonousTimestamps().withTimestampAssigner(GameEvent::eventTime), "raw"));
        CollectSink<GameEvent> game = new CollectSink<>();
        CollectSink<GameEvent> strokes = new CollectSink<>();
        CollectSink<GameEvent> ai = new CollectSink<>();
        CollectSink<CleaningJob.Rejected> rejected = new CollectSink<>();
        out.gameEvents().sinkTo(game);
        out.strokes().sinkTo(strokes);
        out.aiEvents().sinkTo(ai);
        out.rejected().sinkTo(rejected);
        env.executeAndWait("cleaning", Duration.ofSeconds(20));
        return new Run(game.values(), strokes.values(), ai.values(), rejected.values());
    }

    private static List<String> ids(List<GameEvent> events) {
        return events.stream().map(GameEvent::eventId).sorted().collect(Collectors.toList());
    }

    @Test
    void eventsAreRoutedByKind() throws Exception {
        Run r = run(List.of(
                event("e1", "doodle-room", "GUESS", "K3QX7", "{" + TURN + ",\"playerId\":\"p1\",\"isBot\":false,\"kind\":\"close\"}"),
                event("e2", "doodle-room", "STROKE", "K3QX7", "{" + TURN + ",\"pointCount\":12}"),
                event("e3", "ai-player", "AI_ERROR", "K3QX7", "{\"stage\":\"guess\",\"errorKind\":\"Timeout\"}"),
                event("e4", "doodle-room", "TURN_STARTED", "K3QX7", "{" + TURN + ",\"round\":1,\"drawerId\":\"p2\",\"drawerIsBot\":true}")));
        assertEquals(List.of("e1", "e4"), ids(r.game()));
        assertEquals(List.of("e2"), ids(r.strokes()));
        assertEquals(List.of("e3"), ids(r.ai()));
        assertEquals(List.of(), r.rejected());
    }

    @Test
    void repeatsOfAnEventIdInARoomAreDropped() throws Exception {
        String stroke = "{" + TURN + ",\"pointCount\":5}";
        Run r = run(List.of(
                event("same", "doodle-room", "STROKE", "AAAAA", stroke),
                event("same", "doodle-room", "STROKE", "AAAAA", stroke),
                event("same", "doodle-room", "STROKE", "aaaaa", stroke), // same room, written in lowercase
                event("other", "doodle-room", "STROKE", "AAAAA", stroke)));
        assertEquals(List.of("other", "same"), ids(r.strokes()));
    }

    @Test
    void payloadsMissingRequiredFieldsGoToDeadLetters() throws Exception {
        Run r = run(List.of(
                event("e1", "doodle-room", "GUESS", "K3QX7", "{" + TURN + ",\"playerId\":\"p1\",\"isBot\":false}"),
                event("e2", "doodle-room", "GUESS", "K3QX7", "{" + TURN + ",\"playerId\":\"p1\",\"isBot\":false,\"kind\":\"shouted\"}"),
                event("e3", "doodle-room", "TURN_ENDED", "K3QX7", "{" + TURN + ",\"word\":null,\"reason\":\"drawer_left\","
                        + "\"correctCount\":0,\"guesserCount\":2,\"secondsUsed\":0,\"strokeCount\":0}")));
        List<String> reasons = new ArrayList<>();
        r.rejected().forEach(x -> reasons.add(x.event().eventId() + ": " + x.reason()));
        reasons.sort(null);
        assertEquals(List.of("e1: GUESS is missing kind", "e2: GUESS has unknown kind \"shouted\""), reasons);
        assertEquals(List.of("e3"), ids(r.game()), "a turn that ended before a word was chosen is fine without one");
        JsonObject letter = JsonParser.parseString(r.rejected().get(0).toJson()).getAsJsonObject();
        assertEquals("cleaning", letter.get("stage").getAsString());
        assertTrue(letter.getAsJsonObject("event").has("payload"));
    }

    @Test
    void textAndRoomCodesAreNormalized() throws Exception {
        Run r = run(List.of(
                event("e1", "doodle-room", "WORD_CHOSEN", "k3qx7", "{" + TURN + ",\"word\":\"  Ice   Cream \",\"category\":\"medium\"}"),
                event("e2", "ai-player", "AI_GUESS_ATTEMPT", "k3qx7", "{\"turnId\":\"t1\",\"playerId\":\"p9\",\"attemptNumber\":1,\"guess\":\"ICE cream\"}")));
        GameEvent word = r.game().get(0);
        assertEquals("K3QX7", word.roomCode());
        assertEquals("ice cream", word.string("word"));
        assertEquals(250, word.integer("ingestLagMs"));
        assertEquals("ice cream", r.ai().get(0).string("guess"));
    }
}
