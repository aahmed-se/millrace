import java.nio.file.Path;
import java.util.Arrays;

/** Single entry point for the Java examples. */
public final class Launcher {
    public static void main(String[] args) throws Exception {
        if (args.length < 3) throw usage();
        switch (args[0]) {
            case "thermal" -> {
                var pipeline = SensorAlerts.pipeline();
                var workers = Arrays.asList(args).subList(2, args.length);
                String sink = args[1];
                if (sink.startsWith("--journal=")) {
                    pipeline.to(new Journal(Path.of(sink.substring("--journal=".length()))))
                            .named("Local journal").host(workers);
                } else if (sink.equals("-")) {
                    pipeline.host(workers);
                } else {
                    pipeline.host(workers, sink);
                }
            }
            case "normalize", "scale" -> {
                if (args.length != 3) throw usage();
                var operator = args[0].equals("normalize") ? new Normalize() : new Scale();
                operator.serve(args[1], Integer.parseInt(args[2]));
            }
            case "journal" -> {
                if (args.length != 4) throw usage();
                new Journal(Path.of(args[3])).serve(args[1], Integer.parseInt(args[2]));
            }
            default -> throw usage();
        }
    }

    private static IllegalArgumentException usage() {
        return new IllegalArgumentException("usage: Launcher thermal --journal=PATH|IP:PORT|- WORKER... "
                + "| normalize|scale HOST PORT | journal HOST PORT PATH");
    }
}
