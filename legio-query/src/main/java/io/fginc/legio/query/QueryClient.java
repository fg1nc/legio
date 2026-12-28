package io.fginc.legio.query;

import io.fginc.legio.Aggregator;
import io.fginc.legio.EntryPredicate;
import io.fginc.legio.MapQueries;
import io.fginc.legio.Projection;
import io.fginc.legio.StoredKeys;
import io.fginc.legio.spi.Serializer;
import java.io.Serializable;
import java.util.*;
import java.util.AbstractMap.SimpleImmutableEntry;
import java.util.function.Function;

record QueryClient<K, V>(Serializer serializer, Function<Serializable, List<byte[]>> send)
        implements MapQueries.Client<K, V> {
    @Override
    public Collection<V> values(EntryPredicate<? super K, ? super V> predicate) {
        List<V> values = new ArrayList<>();
        for (byte[] value : query(QuerySpec.Kind.VALUES, predicate, null, null)) {
            values.add(decode(value));
        }
        return Collections.unmodifiableList(values);
    }

    @Override
    public Set<K> keySet(EntryPredicate<? super K, ? super V> predicate) {
        Set<K> keys = new LinkedHashSet<>();
        for (byte[] key : query(QuerySpec.Kind.KEYS, predicate, null, null)) {
            keys.add(decodeKey(key));
        }
        return Collections.unmodifiableSet(keys);
    }

    @Override
    public Set<Map.Entry<K, V>> entrySet(EntryPredicate<? super K, ? super V> predicate) {
        List<byte[]> items = query(QuerySpec.Kind.ENTRIES, predicate, null, null);
        Set<Map.Entry<K, V>> entries = new LinkedHashSet<>();
        for (int i = 0; i + 1 < items.size(); i += 2) {
            entries.add(new SimpleImmutableEntry<K, V>(decodeKey(items.get(i)), decode(items.get(i + 1))));
        }
        return Collections.unmodifiableSet(entries);
    }

    @Override
    public <R> List<R> project(Projection<? super K, ? super V, ? extends R> projection) {
        return project(projection, Predicates.all());
    }

    @Override
    public <R> List<R> project(
            Projection<? super K, ? super V, ? extends R> projection, EntryPredicate<? super K, ? super V> predicate) {
        Objects.requireNonNull(projection, "projection");
        List<R> projected = new ArrayList<>();
        for (byte[] item : query(QuerySpec.Kind.PROJECT, predicate, projection, null)) {
            projected.add(decode(item));
        }
        return Collections.unmodifiableList(projected);
    }

    @Override
    public <R> R aggregate(Aggregator<? super K, ? super V, ?, R> aggregator) {
        return aggregate(aggregator, Predicates.all());
    }

    @Override
    public <R> R aggregate(
            Aggregator<? super K, ? super V, ?, R> aggregator, EntryPredicate<? super K, ? super V> predicate) {
        Objects.requireNonNull(aggregator, "aggregator");
        return combine(aggregator, query(QuerySpec.Kind.AGGREGATE, predicate, null, aggregator));
    }

    private <A, R> R combine(Aggregator<?, ?, A, R> aggregator, List<byte[]> accumulations) {
        A total = aggregator.zero();
        for (byte[] accumulation : accumulations) {
            total = aggregator.combine(total, decode(accumulation));
        }
        return aggregator.result(total);
    }

    private List<byte[]> query(
            QuerySpec.Kind kind,
            EntryPredicate<?, ?> predicate,
            Projection<?, ?, ?> projection,
            Aggregator<?, ?, ?, ?> aggregator) {
        return send.apply(new QuerySpec(kind, Objects.requireNonNull(predicate, "predicate"), projection, aggregator));
    }

    @SuppressWarnings("unchecked")
    private K decodeKey(byte[] bytes) {
        return (K) StoredKeys.decode(serializer, bytes);
    }

    @SuppressWarnings("unchecked")
    private <T> T decode(byte[] bytes) {
        return bytes == null ? null : (T) serializer.fromBytes(bytes);
    }
}
