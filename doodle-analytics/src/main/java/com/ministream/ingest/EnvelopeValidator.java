package com.ministream.ingest;

import com.google.gson.JsonElement;
import com.google.gson.JsonObject;
import com.google.gson.JsonPrimitive;

import java.math.BigDecimal;
import java.time.Clock;
import java.time.Duration;
import java.util.regex.Pattern;

/**
 * Checks the envelope of one incoming event.
 *
 * Only the shared fields are checked here, and the allowed sources and types come from the
 * {@link EventSchema} it is given. The payload just has to be a JSON object, and its
 * contents are the cleaning job's business. That keeps the gateway fast and means a new payload
 * field never needs a gateway change.
 *
 * A valid event comes back as a copy with an {@code ingestTime} field added. Any
 * {@code ingestTime} the sender set is overwritten, since only the gateway knows when the event
 * arrived.
 */
public final class EnvelopeValidator {

    /** Result of checking one event. Exactly one of event and reason is set. */
    public record Result(JsonObject event, String roomCode, long eventTime, String reason) {
        static Result valid(JsonObject event, String roomCode, long eventTime) {
            return new Result(event, roomCode, eventTime, null);
        }

        static Result invalid(String reason) {
            return new Result(null, null, -1, reason);
        }

        public boolean isValid() {
            return reason == null;
        }
    }

    private static final Pattern ROOM_CODE = Pattern.compile("[A-Za-z0-9]{1,16}");
    private static final int MAX_EVENT_ID_LENGTH = 128;

    private final EventSchema schema;
    private final Clock clock;
    private final Duration maxFuture;
    private final Duration maxAge;

    /**
     * @param schema    the sources and event types to accept
     * @param maxFuture how far ahead of the gateway's clock an event time may be, to allow for clock skew
     * @param maxAge    how old an event may be, so a sender stuck retrying for days gets noticed
     */
    public EnvelopeValidator(EventSchema schema, Clock clock, Duration maxFuture, Duration maxAge) {
        this.schema = schema;
        this.clock = clock;
        this.maxFuture = maxFuture;
        this.maxAge = maxAge;
    }

    public static EnvelopeValidator withDefaults(EventSchema schema, Clock clock) {
        return new EnvelopeValidator(schema, clock, Duration.ofMinutes(5), Duration.ofDays(7));
    }

    public Result validate(JsonElement element) {
        if (element == null || !element.isJsonObject()) {
            return Result.invalid("event is not a JSON object");
        }
        JsonObject obj = element.getAsJsonObject();

        String eventId = string(obj, "eventId");
        if (eventId == null || eventId.isEmpty() || eventId.length() > MAX_EVENT_ID_LENGTH) {
            return Result.invalid("eventId must be a string of 1 to " + MAX_EVENT_ID_LENGTH + " characters");
        }

        String source = string(obj, "source");
        if (source == null || !schema.hasSource(source)) {
            return Result.invalid("unknown source " + describe(obj.get("source")));
        }

        String type = string(obj, "type");
        if (type == null || !schema.isKnown(source, type)) {
            return Result.invalid("unknown type " + describe(obj.get("type")) + " for source " + source);
        }

        String roomCode = string(obj, "roomCode");
        if (roomCode == null || !ROOM_CODE.matcher(roomCode).matches()) {
            return Result.invalid("roomCode must be 1 to 16 letters or digits");
        }

        Long eventTime = wholeNumber(obj.get("eventTime"));
        if (eventTime == null) {
            return Result.invalid("eventTime must be a whole number of epoch milliseconds");
        }
        long now = clock.millis();
        if (eventTime > now + maxFuture.toMillis()) {
            return Result.invalid("eventTime is more than " + maxFuture.toMinutes() + " minutes in the future");
        }
        if (eventTime < now - maxAge.toMillis()) {
            return Result.invalid("eventTime is more than " + maxAge.toDays() + " days old");
        }

        JsonElement payload = obj.get("payload");
        if (payload == null || !payload.isJsonObject()) {
            return Result.invalid("payload must be a JSON object");
        }

        JsonObject out = obj.deepCopy();
        out.addProperty("ingestTime", now);
        return Result.valid(out, roomCode, eventTime);
    }

    private static String string(JsonObject obj, String field) {
        JsonElement e = obj.get(field);
        if (e == null || !e.isJsonPrimitive() || !e.getAsJsonPrimitive().isString()) {
            return null;
        }
        return e.getAsString();
    }

    private static Long wholeNumber(JsonElement e) {
        if (e == null || !e.isJsonPrimitive()) {
            return null;
        }
        JsonPrimitive p = e.getAsJsonPrimitive();
        if (!p.isNumber()) {
            return null;
        }
        try {
            BigDecimal value = p.getAsBigDecimal();
            return value.longValueExact();
        } catch (ArithmeticException | NumberFormatException ex) {
            return null;
        }
    }

    /** A short, safe rendering of a bad field for an error message. */
    private static String describe(JsonElement e) {
        if (e == null || e.isJsonNull()) {
            return "(missing)";
        }
        String s = e.toString();
        return s.length() > 40 ? s.substring(0, 40) + "..." : s;
    }
}
