import io.millrace.MapOperator;

public final class Scale extends MapOperator {
    Scale() { super("scale"); }

    @Override public Event map(Event event) {
        return new Event(event.key(), event.ts(), Math.multiplyExact(event.value(), 10));
    }
}
