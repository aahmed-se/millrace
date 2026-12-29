import io.millrace.FilterOperator;
import io.millrace.KeyByOperator;
import io.millrace.MapOperator;
import io.millrace.Pipeline;
import io.millrace.StatefulPipeline;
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

    public static Pipeline pipeline() {
        long threshold = 800;
        return new StatefulPipeline("thermal-alerts", "v1")
            .then(new ValidProbe()).named("Check probe").output("probes.valid")
            .then(new ToCelsius()).named("To Celsius").output("celsius")
            .then(new Above(threshold)).named("Above 80°C").output("alerts.hot")
            .then(new ExcessHeat(threshold)).named("Excess heat").output("excess")
            .then(new BySite()).named("By site").output("alerts.site")
            .window(10000, 8).named("Site totals").output("heat.10s");
    }
}
