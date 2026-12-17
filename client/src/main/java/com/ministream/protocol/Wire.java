package com.ministream.protocol;

import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.EOFException;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;

/**
 * Helpers for the binary protocol. Every message is a 4 byte length followed by a payload.
 * Strings are a 2 byte length and UTF-8 bytes. Byte arrays are a 4 byte length and the raw
 * bytes. A length of -1 means null in both cases.
 */
public final class Wire {

    /** Frames bigger than this are rejected, so a bad length cannot make the broker allocate gigabytes. */
    public static final int MAX_FRAME_BYTES = 64 * 1024 * 1024;

    private Wire() {
    }

    /** Reads one frame, or returns null if the stream ended cleanly before a new frame started. */
    public static ByteBuffer readFrame(DataInputStream in) throws IOException {
        int size;
        try {
            size = in.readInt();
        } catch (EOFException e) {
            return null;
        }
        if (size < 0 || size > MAX_FRAME_BYTES) {
            throw new IOException("frame size " + size + " is out of range");
        }
        byte[] payload = new byte[size];
        in.readFully(payload);
        return ByteBuffer.wrap(payload);
    }

    public static void writeFrame(DataOutputStream out, byte[] payload) throws IOException {
        out.writeInt(payload.length);
        out.write(payload);
        out.flush();
    }

    public static void writeString(DataOutputStream out, String s) throws IOException {
        if (s == null) {
            out.writeShort(-1);
            return;
        }
        byte[] b = s.getBytes(StandardCharsets.UTF_8);
        if (b.length > Short.MAX_VALUE) {
            throw new IllegalArgumentException("string is too long for the wire format");
        }
        out.writeShort(b.length);
        out.write(b);
    }

    public static String readString(ByteBuffer buf) {
        short len = buf.getShort();
        if (len == -1) {
            return null;
        }
        if (len < 0 || len > buf.remaining()) {
            throw new IllegalArgumentException("bad string length " + len);
        }
        byte[] b = new byte[len];
        buf.get(b);
        return new String(b, StandardCharsets.UTF_8);
    }

    public static void writeBytes(DataOutputStream out, byte[] b) throws IOException {
        if (b == null) {
            out.writeInt(-1);
            return;
        }
        out.writeInt(b.length);
        out.write(b);
    }

    public static byte[] readBytes(ByteBuffer buf) {
        int len = buf.getInt();
        if (len == -1) {
            return null;
        }
        if (len < 0 || len > buf.remaining()) {
            throw new IllegalArgumentException("bad bytes length " + len);
        }
        byte[] b = new byte[len];
        buf.get(b);
        return b;
    }

    /** Something that writes fields to a DataOutputStream. */
    @FunctionalInterface
    public interface Writer {
        void write(DataOutputStream out) throws IOException;
    }

    /** Runs a writer against an in-memory buffer and returns the bytes. */
    public static byte[] build(Writer writer) {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        try (DataOutputStream out = new DataOutputStream(bytes)) {
            writer.write(out);
        } catch (IOException e) {
            // Writing to memory does not fail, so this would be a bug.
            throw new UncheckedIOException(e);
        }
        return bytes.toByteArray();
    }
}
