package com.ministream.broker;

import com.ministream.protocol.Wire;

import java.io.BufferedInputStream;
import java.io.BufferedOutputStream;
import java.io.Closeable;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.SocketException;
import java.nio.ByteBuffer;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * TCP front end for a {@link Broker}.
 *
 * Each connection gets its own thread that reads a request, handles it, and writes the
 * response before reading the next one. So responses on a connection always come back in
 * request order, which is the same promise Kafka makes per connection. A long poll fetch only
 * ties up its own connection's thread, so other clients are not blocked by it.
 */
public final class BrokerServer implements Closeable {

    private static final System.Logger LOG = System.getLogger(BrokerServer.class.getName());

    private final Broker broker;
    private final ServerSocket serverSocket;
    private final ExecutorService connectionThreads;
    private final Set<Socket> openSockets = ConcurrentHashMap.newKeySet();
    private final Thread acceptThread;
    private volatile boolean running = true;

    private BrokerServer(Broker broker, ServerSocket serverSocket) {
        this.broker = broker;
        this.serverSocket = serverSocket;
        AtomicInteger counter = new AtomicInteger();
        this.connectionThreads = Executors.newCachedThreadPool(r -> {
            Thread t = new Thread(r, "broker-conn-" + counter.incrementAndGet());
            t.setDaemon(true);
            return t;
        });
        this.acceptThread = new Thread(this::acceptLoop, "broker-accept");
        this.acceptThread.setDaemon(true);
    }

    public static BrokerServer start(Broker broker, int port) throws IOException {
        ServerSocket socket = new ServerSocket();
        socket.setReuseAddress(true);
        socket.bind(new InetSocketAddress(port));
        BrokerServer server = new BrokerServer(broker, socket);
        server.acceptThread.start();
        return server;
    }

    public int port() {
        return serverSocket.getLocalPort();
    }

    private void acceptLoop() {
        while (running) {
            try {
                Socket socket = serverSocket.accept();
                socket.setTcpNoDelay(true);
                openSockets.add(socket);
                connectionThreads.execute(() -> serve(socket));
            } catch (IOException e) {
                if (running) {
                    LOG.log(System.Logger.Level.WARNING, "accept failed", e);
                }
            }
        }
    }

    private void serve(Socket socket) {
        try (socket;
             DataInputStream in = new DataInputStream(new BufferedInputStream(socket.getInputStream()));
             DataOutputStream out = new DataOutputStream(new BufferedOutputStream(socket.getOutputStream()))) {
            while (running) {
                ByteBuffer request = Wire.readFrame(in);
                if (request == null) {
                    return;
                }
                Wire.writeFrame(out, broker.handle(request));
            }
        } catch (SocketException e) {
            // Usually the client hung up or the server is shutting down. Logged in case it is not,
            // since a reset the client did not ask for is otherwise invisible here.
            if (running) {
                LOG.log(System.Logger.Level.INFO, "connection from " + socket.getRemoteSocketAddress() + " ended: " + e);
            }
        } catch (IOException e) {
            if (running) {
                LOG.log(System.Logger.Level.WARNING, "closing connection from " + socket.getRemoteSocketAddress(), e);
            }
        } finally {
            openSockets.remove(socket);
        }
    }

    @Override
    public void close() throws IOException {
        running = false;
        serverSocket.close();
        for (Socket s : openSockets) {
            try {
                s.close();
            } catch (IOException ignored) {
                // closing anyway
            }
        }
        connectionThreads.shutdownNow();
    }
}
