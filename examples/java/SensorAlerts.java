import io.millrace.FilterOperator;
import io.millrace.KeyByOperator;
import io.millrace.MapOperator;
import io.millrace.Pipeline;
import java.util.Arrays;
import java.util.Locale;

/** Site/device key. Convert tenths of °F to tenths of °C, then sum excess heat. */
public final class SensorAlerts {
    static final class ValidProbe extends FilterOperator {
        ValidProbe() { super("valid-probe"); }
        @Override public boolean keep(Event e) {
            return e.key().matches("[a-zA-Z0-9-]+/[a-zA-Z0-9-]+")
                    && e.value() >= -400 && e.value() <= 5000;
        }
    }

    static final class ToCelsius extends MapOperator {
        ToCelsius() { super("to-celsius"); }
        @Override public Event map(Event e) {
            return new Event(e.key(), e.ts(), Math.round((e.value() - 320) * 5.0 / 9));
        }
    }

    static final class Above extends FilterOperator {
        private final long threshold;
        Above(long threshold) { super("above-" + threshold / 10 + "c"); this.threshold = threshold; }
        @Override public boolean keep(Event e) { return e.value() > threshold; }
    }

    static final class ExcessHeat extends MapOperator {
        private final long threshold;
        ExcessHeat(long threshold) { super("excess-heat"); this.threshold = threshold; }
        @Override public Event map(Event e) {
            return new Event(e.key(), e.ts(), e.value() - threshold);
        }
    }

    static final class BySite extends KeyByOperator {
        BySite() { super("by-site"); }
        @Override public String key(Event e) { return e.key().split("/")[0].toLowerCase(Locale.ROOT); }
    }

    public static void main(String[] args) throws Exception {
        long threshold = 800;
        var pipeline = new Pipeline("thermal-alerts", "v1")
            .then(new ValidProbe(), new ToCelsius(), new Above(threshold),
                  new ExcessHeat(threshold), new BySite())
            .window(10000, 8);
        var workers = Arrays.asList(args).subList(1, args.length);
        if (args[0].startsWith("--journal=")) {
            pipeline.to(new Journal(java.nio.file.Path.of(args[0].substring("--journal=".length())))).host(workers);
        } else {
            pipeline.host(workers, args[0]);
        }
    }
}
