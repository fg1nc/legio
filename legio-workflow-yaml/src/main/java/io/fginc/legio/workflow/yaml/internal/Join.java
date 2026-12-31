package io.fginc.legio.workflow.yaml.internal;

import io.fginc.legio.dataset.api.Dataset;
import io.fginc.legio.dataset.api.Row;
import io.fginc.legio.workflow.DatasetInputs;
import io.fginc.legio.workflow.Output;
import java.util.Arrays;
import java.util.List;

/// The rows of two plans put side by side, one for each pair that matches.
public record Join(Plan left, Plan right, Kind kind, Match match) implements Plan {
    /// Which rows the result has.
    public enum Kind {
        /// The pairs that match.
        INNER,
        /// The same, and the rows on the left without a match.
        LEFT,
        /// The same as `INNER`, and the rows on the right without a match.
        RIGHT,
        /// The same as `INNER`, and the rows of both sides without a match.
        OUTER,
        /// The rows on the left that have a match, each once.
        SEMI,
        /// The rows on the left without a match.
        ANTI;

        /// {@return the kind that a file names, or null}
        public static Kind named(String name) {
            return Arrays.stream(values())
                    .filter(kind -> kind.toString().equals(name))
                    .findFirst()
                    .orElse(null);
        }

        public static List<String> names() {
            return Arrays.stream(values()).map(Kind::toString).toList();
        }

        /// Whether the result has the columns on the right.
        public boolean keepsColumns() {
            return this != SEMI && this != ANTI;
        }

        @Override
        public String toString() {
            return name().toLowerCase(java.util.Locale.ROOT);
        }
    }

    @Override
    public Dataset<Row> rows(DatasetInputs in, List<Output<Row, Stored>> from) {
        var both = match;
        var a = both.left(left.rows(in, from), kind == Kind.LEFT || kind == Kind.OUTER || kind == Kind.ANTI);
        var b = both.right(right.rows(in, from), kind == Kind.RIGHT || kind == Kind.OUTER);
        return switch (kind) {
            case INNER -> a.join(b).values().map(pair -> both.row(pair.left(), pair.right()));
            case LEFT ->
                a.leftJoin(b)
                        .values()
                        .map(pair -> both.row(pair.left(), pair.right().value()));
            case RIGHT ->
                b.leftJoin(a).values().map(pair -> both.row(pair.right().value(), pair.left()));
            case OUTER ->
                a.fullJoin(b)
                        .values()
                        .map(pair -> both.row(pair.left().value(), pair.right().value()));
            case SEMI ->
                a.join(b.mapValues(row -> true).reduceByKey((x, y) -> x))
                        .values()
                        .map(pair -> pair.left());
            case ANTI ->
                a.leftJoin(b.mapValues(row -> true).reduceByKey((x, y) -> x))
                        .values()
                        .filter(pair -> !pair.right().present())
                        .map(pair -> pair.left());
        };
    }
}
