package app.desk;

import io.fginc.legio.TaskContext;
import io.fginc.legio.dataset.api.DataSink;
import io.fginc.legio.dataset.api.Row;
import io.fginc.legio.dataset.csv.CsvSink;
import io.fginc.legio.workflow.ExportDestination;
import java.util.Iterator;

/// Files, and a few sinks that behave badly.
public final class Archive implements ExportDestination {
    @Override
    public String name() {
        return "archive";
    }

    @Override
    public DataSink<Row> open(String target) {
        return switch (target) {
            case "nothing" -> null;
            case "once" -> new Once();
            case "deaf" -> new Deaf();
            default -> new Desk.Watched(CsvSink.to(target));
        };
    }

    @Override
    public String describe(Throwable failure) {
        return failure.getMessage();
    }

    record Once() implements DataSink<Row> {
        @Override
        public void write(String writeId, int partition, Iterator<? extends Row> rows, TaskContext task) {
            throw new AssertionError("Never used");
        }
    }

    /// Goes on when a row fails.
    record Deaf() implements DataSink<Row> {
        @Override
        public boolean repeatable() {
            return true;
        }

        @Override
        public void write(String writeId, int partition, Iterator<? extends Row> rows, TaskContext task) {
            try {
                while (rows.hasNext()) rows.next();
            } catch (RuntimeException ignored) {
                // as if everything was there
            }
        }
    }
}
