import io.millrace.Pipeline;
import io.millrace.StatelessPipeline;

public final class Clean {
    public static Pipeline pipeline() {
        return new StatelessPipeline("clean-readings")
                .then(new Normalize()).named("Clean keys").output("readings.clean")
                .then(new Scale()).named("Scale readings").output("readings.scaled");
    }
}
