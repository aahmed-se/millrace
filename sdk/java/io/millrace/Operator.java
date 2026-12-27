package io.millrace;

import java.io.*;
import java.net.*;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.function.UnaryOperator;

/** MR1 operator host for JDK 17+. Return null to filter a row. Calls may be retried. */
public abstract class Operator implements UnaryOperator<Operator.Event> {
    public record Event(String key, long ts, long value) {}
    private static final int MAX_FRAME = 8 * 1024 * 1024;
    private final String name;
    public enum Kind {
        TRANSFORM("transform"), MAP("map"), FILTER("filter"), KEY_BY("keyBy");
        final String label;
        Kind(String label) { this.label = label; }
    }

    protected Operator(String name) { this.name = Pipeline.id(name); }
    public final String name() { return name; }
    public Kind kind() { return Kind.TRANSFORM; }
    @Override public abstract Event apply(Event event);

    public final void serve(String host, int port) throws IOException {
        serve(name, this, host, port);
    }

    static byte[] apply(byte[] bytes, String name, UnaryOperator<Event> fn) throws IOException {
        String[] rows = StandardCharsets.UTF_8.newDecoder()
            .decode(ByteBuffer.wrap(bytes)).toString().split("\n", -1);
        if (!rows[0].equals("MR1\t" + name) || !rows[rows.length - 1].isEmpty() || rows.length > 8194)
            throw new IOException("invalid request or stage name");
        var reply = new StringBuilder("OK\t").append(name).append('\n');
        for (int i = 1; i < rows.length - 1; i++) {
            String[] fields = rows[i].split("\t", -1);
            if (fields.length != 3) throw new IOException("invalid row");
            Event out = fn.apply(new Event(fields[2], Long.parseLong(fields[0]), Long.parseLong(fields[1])));
            if (out == null) continue;
            if (out.ts < 0 || out.ts > 253402300799999L || out.key.isEmpty()
                || out.key.getBytes(StandardCharsets.UTF_8).length > 128
                || !StandardCharsets.UTF_8.newEncoder().canEncode(out.key)
                || out.key.chars().anyMatch(c -> c < 32 || c == 127)) throw new IOException("invalid event");
            reply.append(out.ts).append('\t').append(out.value).append('\t').append(out.key).append('\n');
        }
        return reply.toString().getBytes(StandardCharsets.UTF_8);
    }

    public static void serve(String name, UnaryOperator<Event> fn, String host, int port) throws IOException {
        listen(name, data -> apply(data, name, fn), host, port);
    }

    @FunctionalInterface
    public interface Sink {
        /** Persist before returning. Throw on failure. The same ID may be delivered more than once. */
        void write(String deliveryId, String receiptJson) throws IOException;
    }

    public static void serveSink(String name, Sink sink, String host, int port) throws IOException {
        listen(name, sinkHandler(name, sink), host, port);
    }

    static Handler sinkHandler(String name, Sink sink) {
        return data -> {
            String msg = StandardCharsets.UTF_8.newDecoder().decode(ByteBuffer.wrap(data)).toString();
            int end = msg.indexOf('\n');
            if (end < 0) throw new IOException("missing sink header");
            String[] parts = msg.substring(0, end).split("\t", -1);
            if (parts.length != 3 || !parts[0].equals("S1") || !parts[1].equals(name) || parts[2].isEmpty())
                throw new IOException("unexpected sink message");
            sink.write(parts[2], msg.substring(end + 1));
            return ("ACK\t" + parts[2] + "\n").getBytes(StandardCharsets.UTF_8);
        };
    }

    interface Handler { byte[] handle(byte[] frame) throws IOException; }

    private static void listen(String name, Handler handler, String host, int port) throws IOException {
        try (var server = new ServerSocket()) {
            server.setReuseAddress(true);
            server.bind(new InetSocketAddress(host, port));
            run(server, name, handler);
        }
    }

    static void run(ServerSocket server, String name, Handler handler) throws IOException {
        try (server) {
            System.err.println(name + " listening on " + server.getLocalSocketAddress());
            // Four readers per endpoint. A partial frame only occupies its reader.
            for (int i = 0; i < 3; i++) {
                Thread reader = new Thread(() -> {
                    try { readRequests(server, name, handler); }
                    catch (IOException e) {
                        if (!server.isClosed()) System.err.println(name + ": accept failed (" + e + ")");
                    }
                }, name + "-reader-" + i);
                reader.setDaemon(true);
                reader.start();
            }
            readRequests(server, name, handler);
        }
    }

    private static void readRequests(ServerSocket server, String name, Handler handler) throws IOException {
        while (!server.isClosed()) {
            Socket socket = server.accept();
            try (socket) {
                socket.setSoTimeout(3000);
                var input = new DataInputStream(socket.getInputStream());
                int size = input.readInt();
                if (size <= 0 || size > MAX_FRAME) throw new IOException("invalid length");
                byte[] data = new byte[size];
                input.readFully(data);
                byte[] reply;
                // Existing transforms and journal sinks expect serial callbacks.
                synchronized (handler) { reply = handler.handle(data); }
                var output = new DataOutputStream(socket.getOutputStream());
                output.writeInt(reply.length);
                output.write(reply);
                output.flush();
            } catch (IOException | RuntimeException e) {
                System.err.println(name + ": request failed (" + e + ")");
            }
        }
    }
}
