package io.millrace;

import io.millrace.Operator.Event;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.nio.charset.StandardCharsets;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.function.Function;
import java.util.function.Predicate;
import java.util.function.UnaryOperator;
import java.util.stream.Collectors;

/** Bind each transformation on loopback. The first stdout line is a ready-to-run job. */
public sealed class Pipeline permits StatelessPipeline, StatefulPipeline {
    private final boolean stateless;
    private String backend = "memory";
    private long interval;
    private final String job, revision;
    private final LinkedHashMap<String, Operator> stages = new LinkedHashMap<>();
    private long width = 1000;
    private int shards = 4;
    private SinkOperator target;
    private String current = "@input";
    private final LinkedHashMap<String, Label> labels = new LinkedHashMap<>();

    private static final class Label {
        String name = "", stream = "";
    }

    private static String label(String value) {
        if (value == null || value.isBlank() || value.getBytes(StandardCharsets.UTF_8).length > 64
                || value.chars().anyMatch(c -> c < 32 || c == 127))
            throw new IllegalArgumentException("labels require 1–64 UTF-8 bytes without control characters");
        return value;
    }

    public Pipeline named(String name) {
        String value = label(name);
        labels.computeIfAbsent(current, k -> new Label()).name = value;
        return this;
    }

    public Pipeline output(String stream) {
        if (target != null) throw new IllegalStateException("sink has no output stream");
        String value = label(stream);
        for (var item : labels.entrySet())
            if (!item.getKey().equals(current) && item.getValue().stream.equals(value))
                throw new IllegalArgumentException("duplicate output stream");
        labels.computeIfAbsent(current, k -> new Label()).stream = value;
        return this;
    }

    private static String escape(String value) {
        return value.replace("\\", "\\\\").replace("\"", "\\\"");
    }

    private String labelsJson() {
        return labels.entrySet().stream().map(entry ->
            "{\"operator\":\"" + entry.getKey() + "\",\"name\":\"" + escape(entry.getValue().name)
            + "\",\"stream\":\"" + escape(entry.getValue().stream) + "\"}"
        ).collect(Collectors.joining(","));
    }

    static String id(String name) {
        if (!name.matches("[A-Za-z0-9_-]{1,64}")) throw new IllegalArgumentException("invalid name");
        return name;
    }

    public Pipeline(String job, String revision) {
        this(job, revision, false);
    }

    Pipeline(String job, String revision, boolean stateless) {
        this.stateless = stateless;
        if (stateless) { width = 0; shards = 0; }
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
        if (operators.length > 0) current = operators[operators.length - 1].name();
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

    public Pipeline stateBackend(String name) {
        if (stateless || !("memory".equals(name) || "bloodkv".equals(name)))
            throw new IllegalArgumentException("choose memory or bloodkv on a stateful pipeline");
        backend = name;
        return this;
    }

    public Pipeline checkpointEvery(long batches) {
        if (batches < 0) throw new IllegalArgumentException("expected a nonnegative batch interval");
        interval = batches;
        return this;
    }

    public Pipeline window(long milliseconds, int count) {
        if (stateless) throw new IllegalStateException("stateless pipelines have no window");
        if (target != null) throw new IllegalStateException("sink must be terminal");
        current = "@window";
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
        current = "@sink";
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

    public void host() throws IOException {
        host(stateless ? List.of() : List.of("local"));
    }

    public void host(List<String> workers) throws IOException {
        host(workers, null);
    }

    public void host(List<String> workers, String journal) throws IOException {
        if (target != null && journal != null)
            throw new IllegalArgumentException("choose either an attached or a remote sink");
        if (stateless && !workers.isEmpty()) throw new IllegalArgumentException("stateless pipelines have no reducers");
        String addresses = workers.stream().map(Pipeline::endpoint).collect(Collectors.joining(","));
        String sink = journal == null ? "null" :
                "{\"name\":\"journal\",\"replicas\":[" + endpoint(journal) + "],\"runtime\":\"Java\",\"kind\":\"sink\"}";
        if (target != null) sink = bind(target.name(), "sink", Operator.sinkHandler(target.name(), target));
        var nodes = new java.util.ArrayList<String>();
        for (var op : stages.values()) {
            nodes.add(bind(op.name(), op.kind().label, data -> Operator.apply(data, op.name(), op)));
        }
        System.out.printf("""
            {"job":"%s","revision":"%s","window_ms":%d,"shards":%d,"metadata":"local","stages":[%s],"workers":[%s],"sink":%s,"labels":[%s],"mode":"%s","backend":"%s","checkpoint_every":%d}
            """, job, revision, width, shards, String.join(",", nodes), addresses, sink, labelsJson(),
                    stateless ? "stateless" : "stateful", backend, interval);
        System.out.flush();
        try { new java.util.concurrent.CountDownLatch(1).await(); }
        catch (InterruptedException stop) { Thread.currentThread().interrupt(); }
    }
}
