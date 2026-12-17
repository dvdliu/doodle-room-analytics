package com.ministream.client;

import com.ministream.protocol.ApiKey;
import com.ministream.protocol.MiniStreamException;
import com.ministream.protocol.Wire;

import java.io.BufferedInputStream;
import java.io.BufferedOutputStream;
import java.io.Closeable;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.net.Socket;
import java.nio.ByteBuffer;
import java.util.HashMap;
import java.util.Map;

/**
 * One TCP connection to the broker. Requests are sent one at a time, so it is safe to share a
 * connection across threads, but a long poll fetch will hold it until the fetch returns.
 *
 * If a request fails with a network error, the socket is dropped and the request throws. The
 * next request opens a fresh socket. A failed request is never resent automatically, since the
 * broker may have already applied it, so retrying is left to the caller.
 */
public final class BrokerConnection implements Closeable {

    private final String host;
    private final int port;
    private volatile Socket socket;
    private DataInputStream in;
    private DataOutputStream out;
    private int nextCorrelationId;
    private volatile boolean closed;

    public BrokerConnection(String host, int port) throws IOException {
        this.host = host;
        this.port = port;
        open();
    }

    /** Connects to a "host:port" address. */
    public static BrokerConnection connect(String bootstrap) throws IOException {
        int colon = bootstrap.lastIndexOf(':');
        if (colon < 0) {
            throw new IllegalArgumentException("expected host:port but got " + bootstrap);
        }
        return new BrokerConnection(bootstrap.substring(0, colon), Integer.parseInt(bootstrap.substring(colon + 1)));
    }

    private void open() throws IOException {
        Socket s = new Socket(host, port);
        s.setTcpNoDelay(true);
        socket = s;
        in = new DataInputStream(new BufferedInputStream(s.getInputStream()));
        out = new DataOutputStream(new BufferedOutputStream(s.getOutputStream()));
    }

    private void drop() {
        Socket s = socket;
        socket = null;
        try {
            if (s != null) {
                s.close();
            }
        } catch (IOException ignored) {
            // already broken
        }
    }

    /**
     * Sends a request and waits for its response. Returns the response body positioned just
     * after the error code. Throws MiniStreamException if the broker sent back an error.
     */
    public synchronized ByteBuffer request(ApiKey api, byte[] body) throws IOException {
        if (closed) {
            throw new IOException("connection is closed");
        }
        if (socket == null) {
            open();
        }
        int correlationId = nextCorrelationId++;
        byte[] frame = Wire.build(o -> {
            o.writeShort(api.id);
            o.writeInt(correlationId);
            o.write(body);
        });
        ByteBuffer response;
        try {
            Wire.writeFrame(out, frame);
            response = Wire.readFrame(in);
            if (response == null) {
                throw new IOException("broker closed the connection");
            }
            int got = response.getInt();
            if (got != correlationId) {
                throw new IOException("expected response " + correlationId + " but got " + got);
            }
        } catch (IOException e) {
            drop();
            throw e;
        }
        MiniStreamException.check(response.getShort(), api.name());
        return response;
    }

    /** Partition counts by topic. An empty request asks for every topic. */
    public Map<String, Integer> metadata(String... topics) throws IOException {
        ByteBuffer r = request(ApiKey.METADATA, Wire.build(o -> {
            o.writeInt(topics.length);
            for (String t : topics) {
                Wire.writeString(o, t);
            }
        }));
        int count = r.getInt();
        Map<String, Integer> out = new HashMap<>();
        for (int i = 0; i < count; i++) {
            String name = Wire.readString(r);
            short error = r.getShort();
            int partitions = r.getInt();
            MiniStreamException.check(error, "metadata for " + name);
            out.put(name, partitions);
        }
        return out;
    }

    /** The earliest (which = -2) or latest (which = -1) offset of a partition. */
    public long listOffset(TopicPartition tp, long which) throws IOException {
        return request(ApiKey.LIST_OFFSETS, Wire.build(o -> {
            Wire.writeString(o, tp.topic());
            o.writeInt(tp.partition());
            o.writeLong(which);
        })).getLong();
    }

    /** Not synchronized, so it can cut off a long poll that another thread is waiting on. */
    @Override
    public void close() throws IOException {
        closed = true;
        Socket s = socket;
        if (s != null) {
            s.close();
        }
    }
}
