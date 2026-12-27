package io.millrace;

/** A predicate can pass through or drop the original event. */
public abstract class FilterOperator extends Operator {
    protected FilterOperator(String name) { super(name); }
    public abstract boolean keep(Event event);
    @Override public final Kind kind() { return Kind.FILTER; }
    @Override public final Event apply(Event event) { return keep(event) ? event : null; }
}
