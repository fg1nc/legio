package io.fginc.legio.sql.internal.exec;

import io.fginc.legio.TaskContext;
import io.fginc.legio.dataset.api.DataSource;
import io.fginc.legio.dataset.api.Filter;
import io.fginc.legio.dataset.api.Row;
import io.fginc.legio.dataset.parquet.ParquetSource;
import io.fginc.legio.spi.ServiceDirectory.Capability;
import java.io.IOException;
import java.util.Iterator;
import java.util.List;
import java.util.Set;

/** A Parquet source limited to the parts whose files were checked: a file added since is not read. */
public final class CheckedParquet implements DataSource<Row, ParquetSource.Part> {

    private static final long serialVersionUID = 1L;

    private final ParquetSource source;
    /** Only on the member that plans the query: each task is given its part. */
    private final transient List<ParquetSource.Part> parts;

    private final transient long rows;

    /** @param rows the number of rows in {@code parts} */
    public CheckedParquet(ParquetSource source, List<ParquetSource.Part> parts, long rows) {
        this.source = source;
        this.parts = List.copyOf(parts);
        this.rows = rows;
    }

    /** The same parts, only {@code columns} of their rows read. */
    public CheckedParquet columns(String... columns) {
        return new CheckedParquet(source.columns(columns), parts, rows);
    }

    /** The number of rows, before any filter. Known on the member that plans the query only. */
    public long rows() {
        return rows;
    }

    @Override
    public Set<Capability> requirements() {
        return source.requirements();
    }

    @Override
    public Set<Capability> localRequirements() {
        return source.localRequirements();
    }

    @Override
    public List<ParquetSource.Part> splits() {
        return parts;
    }

    @Override
    public Iterator<Row> read(ParquetSource.Part part, Filter filter, TaskContext task) throws IOException {
        return source.read(part, filter, task);
    }

    @Override
    public boolean accepts(Filter filter) {
        return source.accepts(filter);
    }

    @Override
    public String describe() {
        return source.describe();
    }
}
