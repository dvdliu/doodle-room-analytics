package com.ministream.ingest;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class EventSchemaTest {

    @Test
    void bundledDoodleSchemaHasBothSources() {
        EventSchema schema = EventSchema.doodle();
        assertEquals(10, schema.typesBySource().get("doodle-room").size());
        assertEquals(4, schema.typesBySource().get("ai-player").size());
        assertTrue(schema.isKnown("doodle-room", "GUESS"));
        assertTrue(schema.isKnown("ai-player", "AI_GUESS_ATTEMPT"));
        assertFalse(schema.isKnown("doodle-room", "AI_GUESS_ATTEMPT"), "types belong to one source");
    }

    @Test
    void parsesAnyGameSchema() {
        EventSchema schema = EventSchema.fromJson("{\"sources\": {\"chess\": [\"MOVE\", \"RESIGN\"]}}");
        assertTrue(schema.hasSource("chess"));
        assertTrue(schema.isKnown("chess", "MOVE"));
        assertFalse(schema.hasSource("doodle-room"));
    }

    @Test
    void rejectsMalformedSchemas() {
        assertThrows(IllegalArgumentException.class, () -> EventSchema.fromJson("not json {"));
        assertThrows(IllegalArgumentException.class, () -> EventSchema.fromJson("{}"));
        assertThrows(IllegalArgumentException.class, () -> EventSchema.fromJson("{\"sources\": {}}"));
        assertThrows(IllegalArgumentException.class, () -> EventSchema.fromJson("{\"sources\": {\"chess\": []}}"));
        assertThrows(IllegalArgumentException.class, () -> EventSchema.fromJson("{\"sources\": {\"chess\": \"MOVE\"}}"));
        assertThrows(IllegalArgumentException.class, () -> EventSchema.fromJson("{\"sources\": {\"chess\": [1]}}"));
    }
}
