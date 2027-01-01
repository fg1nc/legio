package app.flow;

import io.fginc.legio.TaskContext;
import io.fginc.legio.dataset.api.DataSource;
import io.fginc.legio.dataset.api.Filter;
import io.fginc.legio.dataset.api.KeyedDataset;
import io.fginc.legio.workflow.DatasetInputs;
import io.fginc.legio.workflow.DatasetTask;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Iterator;
import java.util.List;
import java.util.concurrent.locks.LockSupport;
import java.util.stream.LongStream;

/// Reads the numbers of a file, one partition per line, with a source of the frozen code. A line that starts with
/// [#WAIT] waits for a file of the same name ended by `.go`.
public record Read(String file) implements DatasetTask<Long, Long> {
    public static final String WAIT = "wait ";

    @Override
    public KeyedDataset<Long, Long> plan(DatasetInputs in) {
        return in.read(new Lines(file)).toKeyed(number -> number, number -> -number);
    }

    public record Line(int number) implements DataSource.Split {}

    public record Lines(String file) implements DataSource<Long, Line> {
        @Override
        public List<Line> splits() throws IOException {
            return LongStream.range(0, Files.readAllLines(Path.of(file)).size())
                    .mapToObj(i -> new Line((int) i))
                    .toList();
        }

        @Override
        public Iterator<Long> read(Line line, Filter filter, TaskContext task) throws IOException {
            String numbers = Files.readAllLines(Path.of(file)).get(line.number());
            if (numbers.startsWith(WAIT)) {
                numbers = numbers.substring(WAIT.length());
                while (!Files.exists(Path.of(file + ".go"))) LockSupport.parkNanos(10_000_000);
            }
            return List.of(numbers.split(" ")).stream().map(Long::valueOf).iterator();
        }
    }
}
