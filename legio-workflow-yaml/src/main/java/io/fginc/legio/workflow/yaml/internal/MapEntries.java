package io.fginc.legio.workflow.yaml.internal;

import io.fginc.legio.LegioMap;
import io.fginc.legio.TaskContext;
import io.fginc.legio.api.Consistency;
import io.fginc.legio.api.LegioException;
import io.fginc.legio.dataset.api.DataSink;
import io.fginc.legio.dataset.api.Row;
import io.fginc.legio.workflow.ExportDestination;
import java.net.URLDecoder;
import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.Iterator;

/// The destination of the rows that workflows put in a map of the cluster, each under the value of one column. The
/// other entries of the map stay.
public final class MapEntries implements ExportDestination {
    public static final String NAME = "map";

    /// For discovery by [java.util.ServiceLoader].
    public MapEntries() {}

    /// {@return the target of an export, as [#open] reads it}
    ///
    /// @param key column whose values, never null, are each in one row only
    public static String target(String map, String key) {
        return URLEncoder.encode(key, StandardCharsets.UTF_8) + ":" + map;
    }

    @Override
    public String name() {
        return NAME;
    }

    @Override
    public DataSink<Row> open(String target) {
        int colon = target.indexOf(':');
        if (colon < 0) throw new IllegalArgumentException("Not a target of a MapWriter step");
        return new Entries(
                target.substring(colon + 1), URLDecoder.decode(target.substring(0, colon), StandardCharsets.UTF_8));
    }

    private record Entries(String map, String key) implements DataSink<Row> {
        private static final int PAGE = 1_000;

        /// The same rows give the same entries.
        @Override
        public boolean repeatable() {
            return true;
        }

        @Override
        public void write(String writeId, int partition, Iterator<? extends Row> rows, TaskContext task) {
            var entries = opened(task).withConsistency(Consistency.AVAILABLE);
            var page = new HashMap<Object, Row>();
            while (rows.hasNext()) {
                var row = rows.next();
                page.put(row.get(row.columns().indexOf(key)), row);
                if (page.size() < PAGE) continue;
                entries.putAll(page);
                page.clear();
            }
            if (!page.isEmpty()) entries.putAll(page);
        }

        private LegioMap<Object, Row> opened(TaskContext task) {
            try {
                return task.map(map);
            } catch (LegioException encrypted) {
                // Trying again would not help.
                throw new IllegalStateException("map '" + map + "' is encrypted: members cannot write it");
            }
        }
    }

    /// The other failures can hold the address of a member.
    @Override
    public String describe(Throwable failure) {
        return failure instanceof IllegalStateException || failure instanceof IllegalArgumentException
                ? failure.getMessage()
                : null;
    }
}
