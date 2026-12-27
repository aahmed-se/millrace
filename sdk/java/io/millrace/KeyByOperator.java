package io.millrace;

/** Replace the partition key, retaining event time and value. */
public abstract class KeyByOperator extends Operator {
    protected KeyByOperator(String name) { super(name); }
    public abstract String key(Event event);
    @Override public final Kind kind() { return Kind.KEY_BY; }
    @Override public final Event apply(Event event) {
        return new Event(key(event), event.ts(), event.value());
    }
}
