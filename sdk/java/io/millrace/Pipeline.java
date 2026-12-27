package io.millrace;

import io.millrace.Operator.Event;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.function.Function;
import java.util.function.Predicate;
import java.util.function.UnaryOperator;
import java.util.stream.Collectors;

/** Bind each transformation on loopback. The first stdout line is a ready-to-run job. */
public final class Pipeline {
    private final String job, revision;
    private final LinkedHashMap<String, Operator> stages = new LinkedHashMap<>();
    private long width = 1000;
    private int shards = 4;
    private SinkOperator target;

    static String id(String name) {
        if (!name.matches("[A-Za-z0-9_-]{1,64}")) throw new IllegalArgumentException("invalid name");
        return name;
    }

    public Pipeline(String job, String revision) {
        this.job = id(job);
        this.revision = id(revision);
    }

    public Pipeline then(Operator... operators) {
        if (target != null) throw new IllegalStateException("sink must be terminal");
        var pending = new LinkedHashMap<String, Operator>();
        for (var op : operators) {
            if (stages.containsKey(op.name()) || pending.putIfAbsent(op.name(), op) != null)
                throw new IllegalArgumentException("duplicate stage " + op.name());
        }
        stages.putAll(pending);
        return this;
    }

    public Pipeline map(String name, UnaryOperator<Event> op) {
        return then(new MapOperator(name) {
            @Override public Event map(Event event) { return op.apply(event); }
        });
    }

    public Pipeline filter(String name, Predicate<Event> keep) {
        return then(new FilterOperator(name) {
            @Override public boolean keep(Event event) { return keep.test(event); }
        });
    }

    public Pipeline keyBy(String name, Function<Event,String> key) {
        return then(new KeyByOperator(name) {
            @Override public String key(Event event) { return key.apply(event); }
        });
    }

    public Pipeline window(long milliseconds, int count) {
        if (target != null) throw new IllegalStateException("sink must be terminal");
        width = milliseconds;
        shards = count;
        return this;
    }

    private static String endpoint(String address) {
        if (!address.matches("[0-9a-fA-F.:\\[\\]]+") && !address.equals("local"))
            throw new IllegalArgumentException("expected IP address and port");
        return "\"" + address + "\"";
    }

    public Pipeline to(SinkOperator sink) {
        if (target != null || stages.containsKey(sink.name()))
            throw new IllegalArgumentException("duplicate sink or operator name");
        target = sink;
        return this;
    }

    private static String bind(String name, String kind, Operator.Handler handler) throws IOException {
        var server = new ServerSocket();
        server.bind(new InetSocketAddress("127.0.0.1", 0));
        Thread thread = new Thread(() -> {
            try { Operator.run(server, name, handler); }
            catch (IOException e) { System.err.println(name + " stopped: " + e); }
        }, name);
        thread.setDaemon(true);
        thread.start();
        return """
            {"name":"%s","replicas":["127.0.0.1:%d"],"runtime":"Java","kind":"%s"}
            """.formatted(name, server.getLocalPort(), kind).trim();
    }

    public void host(List<String> workers) throws IOException {
        host(workers, null);
    }

    public void host(List<String> workers, String journal) throws IOException {
        if (target != null && journal != null)
            throw new IllegalArgumentException("choose either an attached or a remote sink");
        String addresses = workers.stream().map(Pipeline::endpoint).collect(Collectors.joining(","));
        String sink = journal == null ? "null" :
                "{\"name\":\"journal\",\"replicas\":[" + endpoint(journal) + "],\"runtime\":\"Java\",\"kind\":\"sink\"}";
        if (target != null) sink = bind(target.name(), "sink", Operator.sinkHandler(target.name(), target));
        var nodes = new java.util.ArrayList<String>();
        for (var op : stages.values()) {
            nodes.add(bind(op.name(), op.kind().label, data -> Operator.apply(data, op.name(), op)));
        }
        System.out.printf("""
            {"job":"%s","revision":"%s","window_ms":%d,"shards":%d,"metadata":"local","stages":[%s],"workers":[%s],"sink":%s}
            """, job, revision, width, shards, String.join(",", nodes), addresses, sink);
        System.out.flush();
        try { new java.util.concurrent.CountDownLatch(1).await(); }
        catch (InterruptedException stop) { Thread.currentThread().interrupt(); }
    }
}
