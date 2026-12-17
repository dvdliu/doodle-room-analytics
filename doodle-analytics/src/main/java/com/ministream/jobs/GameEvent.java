package com.ministream.jobs;

import com.google.gson.JsonElement;
import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import com.ministream.client.ConsumerRecord;

/**
 * One event as the pipeline stores it. The gateway already checked the envelope, so every
 * envelope field is present and well formed. ingestTime is when the gateway received it, or -1
 * if the record has none.
 */
public record GameEvent(String eventId, String source, String type, String roomCode, long eventTime,
                        long ingestTime, JsonObject payload) {

    public static GameEvent parse(ConsumerRecord record) {
        return fromJson(JsonParser.parseString(record.valueString()).getAsJsonObject());
    }

    public static GameEvent fromJson(JsonObject o) {
        return new GameEvent(
                o.get("eventId").getAsString(),
                o.get("source").getAsString(),
                o.get("type").getAsString(),
                o.get("roomCode").getAsString(),
                o.get("eventTime").getAsLong(),
                o.has("ingestTime") ? o.get("ingestTime").getAsLong() : -1,
                o.getAsJsonObject("payload"));
    }

    /** The event in the same JSON shape it arrived in. */
    public String toJson() {
        JsonObject o = new JsonObject();
        o.addProperty("eventId", eventId);
        o.addProperty("source", source);
        o.addProperty("type", type);
        o.addProperty("roomCode", roomCode);
        o.addProperty("eventTime", eventTime);
        if (ingestTime >= 0) {
            o.addProperty("ingestTime", ingestTime);
        }
        o.add("payload", payload);
        return o.toString();
    }

    public boolean is(String eventSource, String eventType) {
        return source.equals(eventSource) && type.equals(eventType);
    }

    public boolean has(String field) {
        JsonElement e = payload.get(field);
        return e != null && !e.isJsonNull();
    }

    public String string(String field) {
        return payload.get(field).getAsString();
    }

    public int integer(String field) {
        return payload.get(field).getAsInt();
    }
}
