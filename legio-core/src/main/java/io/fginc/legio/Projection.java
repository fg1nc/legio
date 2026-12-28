package io.fginc.legio;

import java.io.Serializable;
import java.util.Objects;

/**
 * What a member sends back for each matching entry instead of the whole entry:
 * {@link LegioMap#project}. Runs on the member that is primary for the entry, so only the projected
 * values cross the network.
 *
 * <pre>{@code
 * List<String> names = people.project(Projection.attribute("name"), Predicates.equal("city", "Paris"));
 * List<String> labels = people.project((id, p) -> id + ": " + p.name());
 * }</pre>
 *
 * <p>Travels like an {@link EntryPredicate} (Java serialization, classes on the members' class
 * path). The projected values come back through the configured {@link io.fginc.legio.spi.Serializer};
 * {@code null} is allowed.
 *
 * @param <K> key type
 * @param <V> value type
 * @param <R> projected type
 */
@FunctionalInterface
public interface Projection<K, V, R> extends Serializable {

    /// The value sent back for this entry.
    ///
    /// @param key current entry key
    /// @param value current entry value
    /// @return the value extracted from this entry
    /// @throws Exception if the projection cannot be computed
    R project(K key, V value) throws Exception;

    /// The attribute at `path` (see `io.fginc.legio.query.Predicates`): a record component, a getter, a
    /// public field or a map key of the value, `"__key"` for the key, `"this"` for the value.
    ///
    /// @param <K> input key type
    /// @param <V> input value type
    /// @param <R> type of the projected result
    /// @param path path of the attribute to extract on the primary
    /// @return a projection returning only that attribute
    static <K, V, R> Projection<K, V, R> attribute(String path) {
        return QuerySupport.require().attribute(Objects.requireNonNull(path, "path"));
    }
}
