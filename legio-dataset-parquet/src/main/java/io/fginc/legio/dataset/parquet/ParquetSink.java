package io.fginc.legio.dataset.parquet;

import io.fginc.legio.TaskContext;
import io.fginc.legio.dataset.api.DataSink;
import io.fginc.legio.dataset.api.Row;
import io.fginc.legio.dataset.files.PartFiles;
import io.fginc.legio.spi.ServiceDirectory.Capability;
import java.io.BufferedOutputStream;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Iterator;
import java.util.Objects;
import java.util.Set;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * A dataset of {@link Row}s written as Parquet files, one per partition: {@code part-00000.parquet},
 * {@code part-00001.parquet}... in a directory, then a {@code _SUCCESS} file once every
 * partition is written.
 *
 * <pre>{@code
 * ParquetSchema schema = ParquetSchema.of(
 *         ParquetSchema.required("id", ParquetType.INT64),
 *         ParquetSchema.optional("city", ParquetType.STRING));
 * long written = sales.write(ParquetSink.to("/data/out", schema).codec(ParquetCodec.GZIP));
 * }</pre>
 *
 * <p>Each row gives its values of the schema's columns by name (see {@link ParquetWriter#write(Row)}).
 * Pages are Snappy-compressed unless {@link #codec} says otherwise; see {@link ParquetWriter} for the
 * rest of the layout.
 *
 * <p><b>Once per partition.</b> A partition is written to a hidden temporary file, then renamed to
 * the hidden file of the partition in this write only if no other attempt did it first. The files
 * show under their names at the commit, once every partition is written: a late task of an earlier
 * write never takes a partition of this one, and a write whose caller left shows no file. The
 * directory must show no file of an earlier write, unless {@link #overwriting()}; it must be the same
 * on every member: a shared disk, or a {@code legio:} URI.
 *
 * <p><b>Once per export.</b> The sink is {@linkplain #repeatable() repeatable}: an export
 * {@linkplain io.fginc.legio.dataset.api.Dataset#write(String, DataSink) run again with its id} after a
 * stop, even between two files shown, completes the directory; once {@code _SUCCESS} is there, it
 * changes nothing. The same id with another number of partitions, or in the other file format, is
 * refused; other rows are not detected. {@code _SUCCESS} is a text file that names the export and the
 * 1000 before it in this directory: keep it as long as one of them may run again. An export refused
 * because another one finished in the directory first stays refused, even {@link #overwriting()}.
 *
 * @param location     the directory: a path, or a URI such as {@code legio:/tree/dir}
 * @param schema       the columns of the files
 * @param codec        how pages are compressed
 * @param rowGroupRows the rows of each row group but the last of a file
 * @param overwrite    whether to replace the files of an earlier write in the directory, see {@link #overwriting()}
 */
public record ParquetSink(
        String location, ParquetSchema schema, ParquetCodec codec, int rowGroupRows, boolean overwrite)
        implements DataSink<Row> {

    private static final Logger LOG = LoggerFactory.getLogger(ParquetSink.class);
    private static final String EXTENSION = ".parquet";

    /// Configures Parquet output with the schema used to write the rows.
    ///
    /// @param location the directory: a path, or a URI such as `legio:/tree/dir`
    /// @param schema the columns of the files
    /// @param codec how pages are compressed
    /// @param rowGroupRows the rows of each row group but the last of a file
    /// @param overwrite whether to replace the files of an earlier write in the directory, see [#overwriting()]
    public ParquetSink {
        Objects.requireNonNull(location, "location");
        Objects.requireNonNull(schema, "schema");
        Objects.requireNonNull(codec, "codec");
        ParquetType.checkWritable(schema);
        if (rowGroupRows < 1) {
            throw new IllegalArgumentException("Row groups hold at least one row");
        }
    }

    /// Parquet files of `schema` in directory `location`, Snappy-compressed.
    ///
    /// @param location file location accessible to all executing members
    /// @param schema column names, data types and nullability in output order
    /// @return a sink writing to the selected location
    public static ParquetSink to(String location, ParquetSchema schema) {
        return new ParquetSink(location, schema, ParquetCodec.SNAPPY, ParquetWriter.ROW_GROUP_ROWS, false);
    }

    /// The same sink, compressing pages with `codec`.
    ///
    /// @param codec compression algorithm for the data pages
    /// @return a sink using the specified page compression
    public ParquetSink codec(ParquetCodec codec) {
        return new ParquetSink(location, schema, codec, rowGroupRows, overwrite);
    }

    /// The same sink, with row groups of `rows` rows: smaller ones let filters skip more, finer.
    ///
    /// @param rows positive number of rows per group
    /// @return a sink with the requested row group size
    public ParquetSink rowGroupRows(int rows) {
        return new ParquetSink(location, schema, codec, rows, overwrite);
    }

    /// The same sink, replacing the files of an earlier write in the directory. They stay, with their
    /// `_SUCCESS`, until every new partition is written: a write that fails before its commit changes nothing.
    /// The commit then removes them and shows the new files, without `_SUCCESS` in between.
    ///
    /// @return a sink that replaces an earlier write
    public ParquetSink overwriting() {
        return new ParquetSink(location, schema, codec, rowGroupRows, true);
    }

    @Override
    public Set<Capability> requirements() {
        return ParquetCapability.required(location);
    }

    @Override
    public Set<Capability> localRequirements() {
        return requirements();
    }

    /// {@return `true`: a write run again with its id goes on from the files of the directory}
    @Override
    public boolean repeatable() {
        return true;
    }

    @Override
    public void prepare(String writeId, int partitions) throws IOException {
        PartFiles.prepare(PartFiles.path(location), writeId, partitions, EXTENSION, overwrite);
    }

    @Override
    public void write(String writeId, int partition, Iterator<? extends Row> rows, TaskContext task)
            throws IOException {
        Path directory = PartFiles.path(location);
        Path target = PartFiles.written(directory, writeId, partition, EXTENSION);
        if (PartFiles.isWritten(directory, writeId, partition, EXTENSION)) {
            LOG.debug("Output already written by an earlier attempt");
            return;
        }
        Path temporary = PartFiles.temporary(directory, writeId, partition, EXTENSION);
        long count;
        try (ParquetWriter writer = new ParquetWriter(
                new BufferedOutputStream(Files.newOutputStream(temporary), 1 << 16), schema, codec, rowGroupRows)) {
            while (rows.hasNext()) {
                writer.write(rows.next());
            }
            count = writer.rows();
        } catch (IOException | RuntimeException e) {
            Files.deleteIfExists(temporary);
            throw e;
        }
        if (PartFiles.commit(temporary, target)) {
            LOG.debug("Wrote {} rows on {}", count, task.member());
        } else {
            LOG.debug("Output was written by another attempt first");
        }
    }

    @Override
    public void commit(String writeId, int partitions) throws IOException {
        PartFiles.finish(PartFiles.path(location), writeId, partitions, EXTENSION);
        LOG.info("Wrote {} partitions to {}", partitions, location);
    }
}
