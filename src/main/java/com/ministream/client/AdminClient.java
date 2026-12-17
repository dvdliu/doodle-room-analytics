package com.ministream.client;

import com.ministream.protocol.ApiKey;
import com.ministream.protocol.ErrorCode;
import com.ministream.protocol.MiniStreamException;
import com.ministream.protocol.Wire;

import java.io.Closeable;
import java.io.IOException;
import java.util.Map;

/** Topic management. */
public final class AdminClient implements Closeable {

    private final BrokerConnection conn;

    public AdminClient(String bootstrap) throws IOException {
        this.conn = BrokerConnection.connect(bootstrap);
    }

    public void createTopic(String name, int partitions) throws IOException {
        conn.request(ApiKey.CREATE_TOPIC, Wire.build(o -> {
            Wire.writeString(o, name);
            o.writeInt(partitions);
        }));
    }

    /** Creates the topic unless it already exists. Returns true if it was created. */
    public boolean createTopicIfMissing(String name, int partitions) throws IOException {
        try {
            createTopic(name, partitions);
            return true;
        } catch (MiniStreamException e) {
            if (e.code() == ErrorCode.TOPIC_ALREADY_EXISTS) {
                return false;
            }
            throw e;
        }
    }

    public Map<String, Integer> listTopics() throws IOException {
        return conn.metadata();
    }

    @Override
    public void close() throws IOException {
        conn.close();
    }
}
