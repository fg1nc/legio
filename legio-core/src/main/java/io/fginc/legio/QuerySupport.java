package io.fginc.legio;

import io.fginc.legio.api.LegioException;
import io.fginc.legio.internal.data.Maps;
import io.fginc.legio.internal.serial.SerialFilter;
import java.util.List;
import java.util.ServiceLoader;

/// One stateless service for both halves of the protocol, validated before opening a member.
final class QuerySupport {
    private static final List<MapQueries> PROVIDERS =
            ServiceLoader.load(MapQueries.class, MapQueries.class.getClassLoader()).stream()
                    .limit(2)
                    .map(ServiceLoader.Provider::get)
                    .toList();

    private QuerySupport() {}

    static Maps.QueryCodec codec(SerialFilter filter) {
        return new Maps.QueryCodec() {
            @Override
            public Object decode(byte[] request) throws Exception {
                return TaskCodec.decode(request, filter);
            }

            @Override
            public byte[] encodeError(Throwable error) {
                try {
                    return TaskCodec.encode(error);
                } catch (RuntimeException e) {
                    return TaskCodec.encode(new LegioException("Query failed: " + error));
                }
            }
        };
    }

    static MapQueries provider() {
        return select(PROVIDERS);
    }

    static MapQueries select(List<MapQueries> providers) {
        if (providers.size() > 1)
            throw new LegioException("Multiple query providers. Install only one legio-query provider");
        return providers.isEmpty() ? null : providers.getFirst();
    }

    static MapQueries require() {
        MapQueries provider = provider();
        if (provider == null) throw new LegioException("Install legio-query on the caller and all data members");
        return provider;
    }
}
