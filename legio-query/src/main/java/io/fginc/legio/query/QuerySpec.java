package io.fginc.legio.query;

import io.fginc.legio.Aggregator;
import io.fginc.legio.EntryPredicate;
import io.fginc.legio.Projection;
import java.io.Serial;
import java.io.Serializable;

/**
 * A query as it travels to the members: what to test, and what to send back.
 *
 * @param kind       what each partition returns
 * @param predicate  the entries that take part
 * @param projection for {@link Kind#PROJECT}, else {@code null}
 * @param aggregator for {@link Kind#AGGREGATE}, else {@code null}
 */
record QuerySpec(
        Kind kind, EntryPredicate<?, ?> predicate, Projection<?, ?, ?> projection, Aggregator<?, ?, ?, ?> aggregator)
        implements Serializable {

    @Serial
    private static final long serialVersionUID = 1L;

    /** What a partition sends back. */
    enum Kind {
        /** The stored key of each match. */
        KEYS,
        /** The stored value of each match. */
        VALUES,
        /** The stored key and value of each match, one after the other. */
        ENTRIES,
        /** The serialized projection of each match. */
        PROJECT,
        /** One serialized accumulation for the partition. */
        AGGREGATE
    }
}
