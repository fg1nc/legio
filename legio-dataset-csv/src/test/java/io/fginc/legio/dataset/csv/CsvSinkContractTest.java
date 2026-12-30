package io.fginc.legio.dataset.csv;

import io.fginc.legio.dataset.api.DataSink;
import io.fginc.legio.dataset.api.Row;
import io.fginc.legio.dataset.testing.DataSinkContract;
import io.fginc.legio.dataset.testing.InterruptedFiles;
import io.fginc.legio.dataset.testing.Interruptions;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.io.TempDir;

class CsvSinkContractTest extends DataSinkContract {

    @TempDir
    Path dir;

    @Override
    protected Destination destination(Interruptions interruptions) throws Exception {
        Path out = Files.createTempDirectory(dir, "out").resolve("csv");
        CsvSink sink = CsvSink.to(InterruptedFiles.location(out, interruptions));
        return new Destination() {
            @Override
            public DataSink<Row> sink() {
                return sink;
            }

            @Override
            public DataSink<Row> replacing() {
                return sink.overwriting();
            }

            @Override
            public List<Row> rows() throws Exception {
                List<Row> rows = new ArrayList<>();
                if (Files.exists(out)) {
                    CsvSource source = CsvSource.of(out.toString()).type("id", CsvType.LONG);
                    for (var split : source.splits()) {
                        source.read(split, null, task()).forEachRemaining(rows::add);
                    }
                }
                return rows;
            }
        };
    }
}
