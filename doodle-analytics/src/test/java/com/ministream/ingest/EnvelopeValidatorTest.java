package com.ministream.ingest;

import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import com.google.gson.JsonPrimitive;
import org.junit.jupiter.api.Test;

import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class EnvelopeValidatorTest {

    private static final long NOW = 1_765_990_000_000L;
    private final EnvelopeValidator validator =
            EnvelopeValidator.withDefaults(EventSchema.doodle(), Clock.fixed(Instant.ofEpochMilli(NOW), ZoneOffset.UTC));

    private static JsonObject event() {
        return JsonParser.parseString("""
                {
                  "eventId": "e-1",
                  "source": "doodle-room",
                  "type": "GUESS",
                  "roomCode": "K3QX7",
                  "eventTime": %d,
                  "payload": {"turnId": "t-1", "kind": "close"}
                }""".formatted(NOW - 1000)).getAsJsonObject();
    }

    private String reasonWith(String field, Object value) {
        JsonObject e = event();
        if (value == null) {
            e.remove(field);
        } else if (value instanceof JsonObject o) {
            e.add(field, o);
        } else if (value instanceof Number n) {
            e.add(field, new JsonPrimitive(n));
        } else {
            e.addProperty(field, value.toString());
        }
        EnvelopeValidator.Result r = validator.validate(e);
        assertFalse(r.isValid(), field + "=" + value + " should be rejected");
        return r.reason();
    }

    @Test
    void validEventGetsAnIngestTime() {
        JsonObject in = event();
        in.addProperty("ingestTime", 5);
        EnvelopeValidator.Result r = validator.validate(in);
        assertTrue(r.isValid(), r.reason());
        assertEquals("K3QX7", r.roomCode());
        assertEquals(NOW - 1000, r.eventTime());
        assertEquals(NOW, r.event().get("ingestTime").getAsLong(), "the sender's ingestTime is replaced");
        assertEquals("close", r.event().getAsJsonObject("payload").get("kind").getAsString());
        assertEquals(5, in.get("ingestTime").getAsLong(), "the input is not modified");
    }

    @Test
    void aiPlayerEventsAreAccepted() {
        JsonObject e = event();
        e.addProperty("source", "ai-player");
        e.addProperty("type", "AI_GUESS_ATTEMPT");
        assertTrue(validator.validate(e).isValid());
    }

    @Test
    void rejectsNonObjects() {
        assertFalse(validator.validate(JsonParser.parseString("[1, 2]")).isValid());
        assertFalse(validator.validate(JsonParser.parseString("\"hello\"")).isValid());
        assertFalse(validator.validate(null).isValid());
    }

    @Test
    void rejectsBadEnvelopeFields() {
        assertTrue(reasonWith("eventId", null).startsWith("eventId"));
        assertTrue(reasonWith("eventId", "").startsWith("eventId"));
        assertTrue(reasonWith("eventId", "x".repeat(129)).startsWith("eventId"));
        assertTrue(reasonWith("eventId", 42).startsWith("eventId"), "numbers are not accepted as ids");

        assertEquals("unknown source \"chess\"", reasonWith("source", "chess"));
        assertEquals("unknown source (missing)", reasonWith("source", null));

        assertEquals("unknown type \"AI_GUESS_ATTEMPT\" for source doodle-room", reasonWith("type", "AI_GUESS_ATTEMPT"));
        assertTrue(reasonWith("type", "guess").startsWith("unknown type"), "types are case sensitive");

        assertTrue(reasonWith("roomCode", "K3 QX").startsWith("roomCode"));
        assertTrue(reasonWith("roomCode", "").startsWith("roomCode"));
        assertTrue(reasonWith("roomCode", null).startsWith("roomCode"));

        assertTrue(reasonWith("payload", null).startsWith("payload"));
        assertTrue(reasonWith("payload", "text").startsWith("payload"));
    }

    @Test
    void rejectsBadEventTimes() {
        assertTrue(reasonWith("eventTime", "1765990000000").startsWith("eventTime must be"), "strings are not times");
        assertTrue(reasonWith("eventTime", 1.5).startsWith("eventTime must be"));
        assertTrue(reasonWith("eventTime", null).startsWith("eventTime must be"));
        assertTrue(reasonWith("eventTime", NOW + 6 * 60_000).contains("future"));
        assertTrue(reasonWith("eventTime", NOW - 8L * 24 * 3_600_000).contains("days old"));

        JsonObject slightlyAhead = event();
        slightlyAhead.addProperty("eventTime", NOW + 60_000);
        assertTrue(validator.validate(slightlyAhead).isValid(), "a little clock skew is fine");
    }
}
