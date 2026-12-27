import io.millrace.MapOperator;
import java.util.Locale;

public final class Normalize extends MapOperator {
    Normalize() { super("normalize"); }
    @Override public Event map(Event event) {
        String key = event.key().strip().toLowerCase(Locale.ROOT);
        return key.isEmpty() || event.value() < 0 ? null : new Event(key, event.ts(), event.value());
    }
}
