package io.millrace;

/** Map one event, optionally dropping it by returning null. */
public abstract class MapOperator extends Operator {
    protected MapOperator(String name) { super(name); }
    public abstract Event map(Event event);
    @Override public final Kind kind() { return Kind.MAP; }
    @Override public final Event apply(Event event) { return map(event); }
}
