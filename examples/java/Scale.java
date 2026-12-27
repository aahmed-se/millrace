import io.millrace.Operator;
import io.millrace.Operator.Event;

public final class Scale {
    public static void main(String[] args) throws Exception {
        Operator.serve("scale", e -> new Event(e.key(), e.ts(), Math.multiplyExact(e.value(), 10)),
            args[0], Integer.parseInt(args[1]));
    }
}
