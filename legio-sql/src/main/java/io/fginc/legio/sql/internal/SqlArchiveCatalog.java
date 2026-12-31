package io.fginc.legio.sql.internal;

import io.fginc.legio.LegioConfig;
import io.fginc.legio.engine.MapArchive;
import io.fginc.legio.spi.Serializer;
import io.fginc.legio.spi.StoredEntry;
import io.fginc.legio.sql.SqlMaps;
import io.fginc.legio.sql.SqlSchema;
import java.io.IOException;

/// Validate SQL definitions with the member's record codec, including the canonical constructors.
public final class SqlArchiveCatalog implements MapArchive.Catalog {
    @Override
    public String map() {
        return SqlMaps.DECLARED;
    }

    @Override
    public String backingMap(StoredEntry entry, Serializer serializer) throws IOException {
        try {
            if (!(serializer.fromBytes(entry.key()) instanceof String name)
                    || name.isBlank()
                    || name.startsWith(LegioConfig.RESERVED_MAP_PREFIX)) {
                throw new IOException("Invalid SQL catalogue key");
            }
            if (entry.value().removed()) return null;
            var value = serializer.fromBytes(entry.value().value());
            if (value instanceof SqlSchema) return null;
            if (value instanceof SqlMaps.Managed) return name;
            throw new IOException("Invalid SQL catalogue definition");
        } catch (RuntimeException invalid) {
            // Neither values nor arbitrary codec diagnostics belong in the archive log.
            throw new IOException("Cannot decode SQL catalogue definition");
        }
    }
}
