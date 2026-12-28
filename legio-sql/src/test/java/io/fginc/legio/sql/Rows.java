package io.fginc.legio.sql;

import io.fginc.legio.TaskContext;
import io.fginc.legio.dataset.api.DataSource;
import io.fginc.legio.dataset.api.Filter;
import io.fginc.legio.dataset.api.Row;
import java.util.Iterator;
import java.util.List;
import java.util.stream.IntStream;

/** Rows given by a test, spread over some splits; refuses every filter. */
record Rows(List<Row> rows, int parts) implements DataSource<Row, Rows.Part> {

    record Part(int index) implements DataSource.Split {}

    @Override
    public List<Part> splits() {
        return IntStream.range(0, parts).mapToObj(Part::new).toList();
    }

    @Override
    public Iterator<Row> read(Part part, Filter filter, TaskContext task) {
        return IntStream.range(0, rows.size())
                .filter(i -> i % parts == part.index())
                .mapToObj(rows::get)
                .iterator();
    }
}
