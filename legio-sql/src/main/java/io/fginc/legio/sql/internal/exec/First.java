package io.fginc.legio.sql.internal.exec;

import io.fginc.legio.dataset.api.Dataset;
import io.fginc.legio.dataset.api.Row;
import java.util.Iterator;
import java.util.NoSuchElementException;

/** The first {@code count} rows of each partition: the task does not ask for the next ones. */
public record First(long count) implements Dataset.PartitionFunction<Row, Row> {

    @Override
    public Iterator<Row> apply(Iterator<Row> rows) {
        return new Iterator<>() {
            private long left = count;

            @Override
            public boolean hasNext() {
                return left > 0 && rows.hasNext();
            }

            @Override
            public Row next() {
                if (left == 0) {
                    throw new NoSuchElementException();
                }
                left--;
                return rows.next();
            }
        };
    }
}
