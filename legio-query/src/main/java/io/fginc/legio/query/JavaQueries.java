package io.fginc.legio.query;

import io.fginc.legio.Aggregator;
import io.fginc.legio.EntryPredicate;
import io.fginc.legio.MapConfig;
import io.fginc.legio.Projection;
import io.fginc.legio.StoredKeys;
import io.fginc.legio.api.LegioException;
import io.fginc.legio.spi.QueryStore;
import io.fginc.legio.spi.Serializer;
import java.io.Serializable;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Runs queries on this node, as the primary of the partitions it reads: Java serialization for the
 * predicate, projection and aggregator, the node's {@link Serializer} for keys, values, projections
 * and accumulations. Reads the attributes of indexed maps.
 */
final class JavaQueries implements IndexedStore.Reader {

    private final Serializer serializer;
    /** Parsed index paths, with their cached reflective lookups. */
    private final Map<String, AttributePath> paths = new ConcurrentHashMap<>();

    JavaQueries(Serializer serializer) {
        this.serializer = serializer;
    }

    @Override
    public QueryStore.Plan plan(IndexedStore indexes, String map, Object request) {
        QuerySpec spec = switch (request) {
            case QuerySpec query -> query;
            case EntryPredicate<?, ?> predicate -> new QuerySpec(QuerySpec.Kind.KEYS, predicate, null, null);
            default -> throw new LegioException("Not a query");
        };
        var definitions = indexes.definitions(map);
        return new JavaQuery(spec, indexes, map, definitions.isEmpty() ? null : plan(spec.predicate(), definitions));
    }

    @Override
    public Object[] attributes(List<String> names, byte[] key, byte[] value) {
        Object k = null;
        Object v = serializer.fromBytes(value);
        Object[] attributes = new Object[names.size()];
        for (int i = 0; i < attributes.length; i++) {
            AttributePath path = paths.computeIfAbsent(names.get(i), AttributePath::new);
            if (k == null && path.readsKey()) {
                k = StoredKeys.decode(serializer, key);
            }
            attributes[i] = Attributes.canonical(path.read(k, v));
        }
        return attributes;
    }

    @Override
    public Comparator<Object> order() {
        return Attributes.ORDER;
    }

    /** The index lookups that cover the matches of {@code predicate}; {@code null} for a scan. */
    static IndexLookup plan(EntryPredicate<?, ?> predicate, Map<String, MapConfig.IndexType> indexes) {
        return switch (predicate) {
            case Predicates.In in
            when indexes.containsKey(in.attribute().path()) ->
                new IndexLookup.Equal(in.attribute().path(), withNearestDoubles(in.values()));
            case Predicates.Range r when indexes.get(r.attribute().path()) == MapConfig.IndexType.SORTED -> range(r);
            case Predicates.And and -> {
                List<IndexLookup> lookups = new ArrayList<>();
                for (EntryPredicate<?, ?> p : and.predicates()) {
                    IndexLookup lookup = plan(p, indexes);
                    if (lookup != null) {
                        lookups.add(lookup);
                    }
                }
                yield lookups.isEmpty()
                        ? null
                        : lookups.size() == 1 ? lookups.getFirst() : new IndexLookup.All(lookups);
            }
            case Predicates.Or or -> {
                List<IndexLookup> lookups = new ArrayList<>();
                for (EntryPredicate<?, ?> p : or.predicates()) {
                    IndexLookup lookup = plan(p, indexes);
                    if (lookup == null) {
                        yield null;
                    }
                    lookups.add(lookup);
                }
                yield new IndexLookup.Any(lookups);
            }
            default -> null;
        };
    }

    /**
     * The index keys an {@code in} may find: each constant, and the nearest {@code double} of a
     * decimal one, which a {@code double} attribute matches ({@link Attributes#match}).
     */
    private static List<Object> withNearestDoubles(List<Serializable> constants) {
        List<Object> keys = new ArrayList<>(constants);
        for (Object constant : constants) {
            Double rounded = Attributes.nearestDouble(constant);
            if (rounded != null) {
                keys.add(rounded);
            }
        }
        return List.copyOf(keys);
    }

    /**
     * The sorted-index range a condition may find. A decimal bound becomes the wider of itself and its
     * nearest {@code double}, inclusive: the candidates cover both, and the query tests each one.
     */
    private static IndexLookup.Range range(Predicates.Range r) {
        Object from = r.from();
        boolean fromInclusive = r.fromInclusive();
        Double fromRounded = Attributes.nearestDouble(from);
        if (fromRounded != null) {
            from = Attributes.ORDER.compare(fromRounded, from) < 0 ? fromRounded : from;
            fromInclusive = true;
        }
        Object to = r.to();
        boolean toInclusive = r.toInclusive();
        Double toRounded = Attributes.nearestDouble(to);
        if (toRounded != null) {
            to = Attributes.ORDER.compare(toRounded, to) > 0 ? toRounded : to;
            toInclusive = true;
        }
        return new IndexLookup.Range(r.attribute().path(), from, fromInclusive, to, toInclusive);
    }

    private final class JavaQuery implements QueryStore.Plan {

        private final QuerySpec spec;
        private final boolean everything;

        private final IndexedStore indexes;
        private final String map;
        private final IndexLookup lookup;

        JavaQuery(QuerySpec spec, IndexedStore indexes, String map, IndexLookup lookup) {
            this.indexes = indexes;
            this.map = map;
            this.lookup = lookup;
            this.spec = spec;
            this.everything = spec.predicate() instanceof Predicates.All;
        }

        @Override
        public java.util.Collection<byte[]> candidates(int partition) {
            return lookup == null ? null : indexes.candidates(partition, map, lookup);
        }

        @Override
        public List<byte[]> run(List<? extends QueryStore.Entry> entries) throws Exception {
            QuerySpec.Kind kind = spec.kind();
            if (everything && kind != QuerySpec.Kind.PROJECT && kind != QuerySpec.Kind.AGGREGATE) {
                return raw(kind, entries);
            }
            @SuppressWarnings("unchecked")
            Aggregator<Object, Object, Object, Object> aggregator =
                    (Aggregator<Object, Object, Object, Object>) spec.aggregator();
            Object accumulation = aggregator == null ? null : aggregator.zero();
            List<byte[]> items = new ArrayList<>();
            for (QueryStore.Entry entry : entries) {
                Object key = StoredKeys.decode(serializer, entry.key());
                Object value = serializer.fromBytes(entry.value());
                if (!everything && !Predicates.test(spec.predicate(), key, value)) {
                    continue;
                }
                switch (kind) {
                    case KEYS -> items.add(entry.key());
                    case VALUES -> items.add(entry.value());
                    case ENTRIES -> {
                        items.add(entry.key());
                        items.add(entry.value());
                    }
                    case PROJECT -> items.add(serializer.toBytes(project(key, value)));
                    case AGGREGATE -> accumulation = aggregator.add(accumulation, key, value);
                }
            }
            if (aggregator != null) {
                items.add(serializer.toBytes(accumulation));
            }
            return items;
        }

        private Object project(Object key, Object value) throws Exception {
            @SuppressWarnings("unchecked")
            Projection<Object, Object, Object> projection = (Projection<Object, Object, Object>) spec.projection();
            return projection.project(key, value);
        }

        private static List<byte[]> raw(QuerySpec.Kind kind, List<? extends QueryStore.Entry> entries) {
            List<byte[]> items = new ArrayList<>(kind == QuerySpec.Kind.ENTRIES ? 2 * entries.size() : entries.size());
            for (QueryStore.Entry entry : entries) {
                if (kind != QuerySpec.Kind.VALUES) {
                    items.add(entry.key());
                }
                if (kind != QuerySpec.Kind.KEYS) {
                    items.add(entry.value());
                }
            }
            return items;
        }
    }
}
