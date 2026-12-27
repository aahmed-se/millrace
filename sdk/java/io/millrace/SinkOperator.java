package io.millrace;

import java.io.IOException;

/** S1 receipt handler. Return only after durable persistence. IDs can repeat. */
public abstract class SinkOperator implements Operator.Sink {
    private final String name;
    protected SinkOperator(String name) { this.name = Pipeline.id(name); }
    public final String name() { return name; }
    @Override public abstract void write(String deliveryId, String receiptJson) throws IOException;
    public final void serve(String host, int port) throws IOException {
        Operator.serveSink(name, this, host, port);
    }
}
