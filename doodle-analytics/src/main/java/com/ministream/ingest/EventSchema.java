package com.ministream.ingest;

import com.google.gson.JsonArray;
import com.google.gson.JsonElement;
import com.google.gson.JsonObject;
import com.google.gson.JsonParseException;
import com.google.gson.JsonParser;

import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.Map;
import java.util.Set;

/**
 * Which event sources the gateway accepts and which event types each one may send.
 *
 * The gateway itself knows nothing about games. It is handed a schema at startup, read from a
 * JSON file shaped like this.
 *
 * <pre>
 * { "sources": { "doodle-room": ["GUESS", "TURN_ENDED"], "ai-player": ["AI_GUESS_ATTEMPT"] } }
 * </pre>
 */
public record EventSchema(Map<String, Set<String>> typesBySource) {

    /** The schema for Doodle Room and the AI player, bundled with this module. */
    public static final String DOODLE_RESOURCE = "/doodle-event-schema.json";

    public EventSchema {
        if (typesBySource.isEmpty()) {
            throw new IllegalArgumentException("a schema needs at least one source");
        }
        Map<String, Set<String>> copy = new LinkedHashMap<>();
        typesBySource.forEach((source, types) -> copy.put(source, Set.copyOf(types)));
        typesBySource = Map.copyOf(copy);
    }

    public boolean hasSource(String source) {
        return typesBySource.containsKey(source);
    }

    public boolean isKnown(String source, String type) {
        Set<String> types = typesBySource.get(source);
        return types != null && types.contains(type);
    }

    public static EventSchema doodle() {
        try (InputStream in = EventSchema.class.getResourceAsStream(DOODLE_RESOURCE)) {
            if (in == null) {
                throw new IllegalStateException(DOODLE_RESOURCE + " is missing from the jar");
            }
            return fromJson(new String(in.readAllBytes(), StandardCharsets.UTF_8));
        } catch (IOException e) {
            throw new IllegalStateException("could not read " + DOODLE_RESOURCE, e);
        }
    }

    public static EventSchema load(Path path) throws IOException {
        return fromJson(Files.readString(path));
    }

    /** Parses a schema, throwing IllegalArgumentException with a clear message if it is malformed. */
    public static EventSchema fromJson(String json) {
        JsonElement root;
        try {
            root = JsonParser.parseString(json);
        } catch (JsonParseException e) {
            throw new IllegalArgumentException("schema is not valid JSON", e);
        }
        if (!root.isJsonObject() || !root.getAsJsonObject().has("sources")
                || !root.getAsJsonObject().get("sources").isJsonObject()) {
            throw new IllegalArgumentException("schema needs a \"sources\" object");
        }
        JsonObject sources = root.getAsJsonObject().getAsJsonObject("sources");
        Map<String, Set<String>> out = new LinkedHashMap<>();
        for (Map.Entry<String, JsonElement> source : sources.entrySet()) {
            if (source.getKey().isEmpty() || !source.getValue().isJsonArray()) {
                throw new IllegalArgumentException("source " + source.getKey() + " needs a list of event types");
            }
            JsonArray types = source.getValue().getAsJsonArray();
            Set<String> names = new LinkedHashSet<>();
            for (JsonElement type : types) {
                if (!type.isJsonPrimitive() || !type.getAsJsonPrimitive().isString() || type.getAsString().isEmpty()) {
                    throw new IllegalArgumentException("event types for " + source.getKey() + " must be non-empty strings");
                }
                names.add(type.getAsString());
            }
            if (names.isEmpty()) {
                throw new IllegalArgumentException("source " + source.getKey() + " has no event types");
            }
            out.put(source.getKey(), names);
        }
        return new EventSchema(out);
    }
}
