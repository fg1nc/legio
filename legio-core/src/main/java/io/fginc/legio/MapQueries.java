package io.fginc.legio;

import io.fginc.legio.spi.Serializer;
import java.io.Serializable;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Function;

/// Optional Java query operations. The member handles serialization, routing and remote errors.
public interface MapQueries extends io.fginc.legio.spi.QueryStore.Provider<MapConfig.IndexType> {
    <K, V> Client<K, V> client(Serializer serializer, Function<Serializable, List<byte[]>> send);

    <K, V, R> Projection<K, V, R> attribute(String path);

    /** Reads the text form of a condition; {@link IllegalArgumentException} when it is not one. */
    <K, V> EntryPredicate<K, V> where(String expression);

    String dataPath(String name);

    void validate(String path);

    interface Client<K, V> {
        Collection<V> values(EntryPredicate<? super K, ? super V> predicate);

        Set<K> keySet(EntryPredicate<? super K, ? super V> predicate);

        Set<Map.Entry<K, V>> entrySet(EntryPredicate<? super K, ? super V> predicate);

        <R> List<R> project(Projection<? super K, ? super V, ? extends R> projection);

        <R> List<R> project(
                Projection<? super K, ? super V, ? extends R> projection,
                EntryPredicate<? super K, ? super V> predicate);

        <R> R aggregate(Aggregator<? super K, ? super V, ?, R> aggregator);

        <R> R aggregate(
                Aggregator<? super K, ? super V, ?, R> aggregator, EntryPredicate<? super K, ? super V> predicate);
    }
}
