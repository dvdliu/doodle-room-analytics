package com.ministream.jobs;

import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import com.ministream.client.ConsumerRecord;

/**
 * One event as the gateway stored it in raw-events. The gateway already checked the envelope, so
 * every field here is present and well formed.
 */
public record GameEvent(String eventId, String source, String type, String roomCode, long eventTime, JsonObject payload) {

    public static GameEvent parse(ConsumerRecord record) {
        JsonObject o = JsonParser.parseString(record.valueString()).getAsJsonObject();
        return new GameEvent(
                o.get("eventId").getAsString(),
                o.get("source").getAsString(),
                o.get("type").getAsString(),
                o.get("roomCode").getAsString(),
                o.get("eventTime").getAsLong(),
                o.getAsJsonObject("payload"));
    }

    public boolean is(String eventSource, String eventType) {
        return source.equals(eventSource) && type.equals(eventType);
    }

    public String string(String field) {
        return payload.get(field).getAsString();
    }

    public int integer(String field) {
        return payload.get(field).getAsInt();
    }
}
