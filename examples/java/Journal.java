import io.millrace.SinkOperator;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;

/** Append delivery ID and JSON to a dedicated journal. Duplicate IDs are possible. */
public final class Journal extends SinkOperator {
    private final Path path;
    public Journal(Path path) { super("journal"); this.path = path; }

    @Override public void write(String id, String receipt) throws IOException {
        var row = ByteBuffer.wrap((id + "\t" + receipt + "\n").getBytes(StandardCharsets.UTF_8));
        try (var file = FileChannel.open(path, StandardOpenOption.CREATE,
                StandardOpenOption.WRITE, StandardOpenOption.APPEND)) {
            while (row.hasRemaining()) file.write(row);
            file.force(true);
        }
    }

    public static void main(String[] args) throws Exception {
        new Journal(Path.of(args[2])).serve(args[0], Integer.parseInt(args[1]));
    }
}
