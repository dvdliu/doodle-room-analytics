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
import java.util.Map;

/**
 * One TCP connection to the broker. Requests are sent one at a time, so it is safe to share a
 * connection across threads, but a long poll fetch will hold it until the fetch returns.
 */
public final class BrokerConnection implements Closeable {

    private final Socket socket;
    private final DataInputStream in;
    private final DataOutputStream out;
    private int nextCorrelationId;

    public BrokerConnection(String host, int port) throws IOException {
        this.socket = new Socket(host, port);
        socket.setTcpNoDelay(true);
        this.in = new DataInputStream(new BufferedInputStream(socket.getInputStream()));
        this.out = new DataOutputStream(new BufferedOutputStream(socket.getOutputStream()));
    }

    /** Connects to a "host:port" address. */
    public static BrokerConnection connect(String bootstrap) throws IOException {
        int colon = bootstrap.lastIndexOf(':');
        if (colon < 0) {
            throw new IllegalArgumentException("expected host:port but got " + bootstrap);
        }
        return new BrokerConnection(bootstrap.substring(0, colon), Integer.parseInt(bootstrap.substring(colon + 1)));
    }

    /**
     * Sends a request and waits for its response. Returns the response body positioned just
     * after the error code. Throws MiniStreamException if the broker sent back an error.
     */
    public synchronized ByteBuffer request(ApiKey api, byte[] body) throws IOException {
        int correlationId = nextCorrelationId++;
        byte[] frame = Wire.build(o -> {
            o.writeShort(api.id);
            o.writeInt(correlationId);
            o.write(body);
        });
        Wire.writeFrame(out, frame);
        ByteBuffer response = Wire.readFrame(in);
        if (response == null) {
            throw new IOException("broker closed the connection");
        }
        int got = response.getInt();
        if (got != correlationId) {
            throw new IOException("expected response " + correlationId + " but got " + got);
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
        Map<String, Integer> out = new java.util.HashMap<>();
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

    @Override
    public void close() throws IOException {
        socket.close();
    }
}
