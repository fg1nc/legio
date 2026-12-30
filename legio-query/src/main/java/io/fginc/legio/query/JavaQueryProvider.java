package io.fginc.legio.query;

import io.fginc.legio.EntryPredicate;
import io.fginc.legio.MapConfig.IndexType;
import io.fginc.legio.MapQueries;
import io.fginc.legio.Projection;
import io.fginc.legio.spi.PartitionStore;
import io.fginc.legio.spi.QueryStore;
import io.fginc.legio.spi.Serializer;
import java.io.Serializable;
import java.util.List;
import java.util.Map;
import java.util.function.Function;

/// Java queries on the caller and on the primary. All state belongs to one member or map handle.
public final class JavaQueryProvider implements MapQueries {
    public JavaQueryProvider() {}

    @Override
    public QueryStore<IndexType> open(
            PartitionStore store,
            int partitions,
            Function<String, Map<String, IndexType>> indexes,
            Serializer serializer) {
        var indexed = new IndexedStore(store, partitions, indexes);
        indexed.readAttributesWith(new JavaQueries(serializer));
        return indexed;
    }

    @Override
    public <K, V> Client<K, V> client(Serializer serializer, Function<Serializable, List<byte[]>> send) {
        return new QueryClient<>(serializer, send);
    }

    @Override
    public <K, V, R> Projection<K, V, R> attribute(String path) {
        return new AttributeProjection<>(new AttributePath(path));
    }

    @Override
    public <K, V> EntryPredicate<K, V> where(String expression) {
        return Predicates.where(expression);
    }

    @Override
    public String dataPath(String name) {
        return Predicates.dataPath(name);
    }

    @Override
    public void validate(String path) {
        new AttributePath(path);
    }
}
