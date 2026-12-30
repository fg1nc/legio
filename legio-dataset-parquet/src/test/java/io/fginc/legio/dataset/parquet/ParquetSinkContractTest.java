package io.fginc.legio.dataset.parquet;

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

class ParquetSinkContractTest extends DataSinkContract {

    private static final ParquetSchema SCHEMA = ParquetSchema.of(
            ParquetSchema.required("id", ParquetType.INT64), ParquetSchema.optional("city", ParquetType.STRING));

    @TempDir
    Path dir;

    @Override
    protected Destination destination(Interruptions interruptions) throws Exception {
        Path out = Files.createTempDirectory(dir, "out").resolve("parquet");
        ParquetSink sink = ParquetSink.to(InterruptedFiles.location(out, interruptions), SCHEMA);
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
                    ParquetSource source = ParquetSource.of(out.toString());
                    for (var split : source.splits()) {
                        source.read(split, null, task()).forEachRemaining(rows::add);
                    }
                }
                return rows;
            }
        };
    }
}
