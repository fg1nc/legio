package io.fginc.legio.workflow.yaml.internal;

import io.fginc.legio.dataset.api.BroadcastLimit;
import io.fginc.legio.dataset.api.Dataset;
import io.fginc.legio.dataset.api.Row;

/// The rows of a plan, as many as there were, with columns found in a small table. The table is copied to the members,
/// so that the rows do not move. A table that is too large for that is joined instead.
public record Lookup(Plan input, Plan table, Match match) implements Plan {
    @Override
    public Dataset<Row> rows(Inputs in) {
        var both = match;
        var small = both.right(table.rows(in), false).reduceByKey((a, b) -> both.same(a, b));
        return both.left(input.rows(in), true)
                .broadcastLeftJoin(small, BroadcastLimit.DEFAULT.withFallback(true))
                .values()
                .map(pair -> both.row(pair.left(), pair.right().value()));
    }
}
