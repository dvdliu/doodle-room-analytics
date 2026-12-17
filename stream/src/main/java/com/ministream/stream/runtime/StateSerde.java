package com.ministream.stream.runtime;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;

/**
 * Turns operator state into bytes and back with Java serialization. Keys, accumulators, and
 * anything else kept in state must be Serializable. Flink writes its own serializers per type
 * to make this fast and to let state change shape over time. Java serialization keeps this
 * engine simple at the cost of speed and size.
 */
public final class StateSerde {

    private StateSerde() {
    }

    public static byte[] toBytes(Object state) throws IOException {
        if (state == null) {
            return null;
        }
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        try (ObjectOutputStream out = new ObjectOutputStream(bytes)) {
            out.writeObject(state);
        }
        return bytes.toByteArray();
    }

    public static Object fromBytes(byte[] bytes) throws IOException {
        if (bytes == null) {
            return null;
        }
        try (ObjectInputStream in = new ObjectInputStream(new ByteArrayInputStream(bytes))) {
            return in.readObject();
        } catch (ClassNotFoundException e) {
            throw new IOException("checkpoint holds a class this job does not have", e);
        }
    }
}
