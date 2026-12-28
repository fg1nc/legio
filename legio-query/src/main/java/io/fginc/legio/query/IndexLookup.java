package io.fginc.legio.query;

import java.util.List;

/** Keys an index finds: candidates, which the query still tests. */
sealed interface IndexLookup {

    /** Entries whose attribute equals one of {@code values}. */
    record Equal(String attribute, List<Object> values) implements IndexLookup {}

    /** Entries whose attribute is within the bounds of a sorted index; a {@code null} bound is open. */
    record Range(String attribute, Object from, boolean fromInclusive, Object to, boolean toInclusive)
            implements IndexLookup {}

    /** The keys every lookup finds. */
    record All(List<IndexLookup> lookups) implements IndexLookup {}

    /** The keys any lookup finds. */
    record Any(List<IndexLookup> lookups) implements IndexLookup {}
}
