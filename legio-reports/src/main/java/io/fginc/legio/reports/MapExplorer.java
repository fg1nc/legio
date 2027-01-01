package io.fginc.legio.reports;

import io.fginc.legio.ClusterInfo;
import io.fginc.legio.LegioConfig;
import io.fginc.legio.LegioNode;
import io.fginc.legio.MapInfo;
import io.fginc.legio.MapSummary;
import java.util.TreeMap;
import java.util.function.Predicate;

/** A page of aggregate counters, shared by the console and the server. Never opens a map. */
public final class MapExplorer {
    private MapExplorer() {}

    /** @param info the cluster as {@link LegioNode#clusterInfo()} gives it, which may be a few seconds old */
    public static Json overview(
            LegioNode node, ClusterInfo info, Predicate<String> readable, String group, String start) {
        if (group != null && !group.equals("apps") && !group.equals("system")) {
            throw new IllegalArgumentException("Expected group=apps or group=system");
        }
        int offset = start == null ? 0 : Integer.parseInt(start);
        if (offset < 0) throw new IllegalArgumentException("Expected a non-negative offset");
        var visible = new TreeMap<String, MapInfo>();
        for (var map : info.maps()) {
            if (readable.test(map.name())) visible.put(map.name(), map);
        }
        // An empty map may exist only as a local handle or an explicit configuration.
        for (String name : node.localMapNames()) {
            if (readable.test(name)) visible.putIfAbsent(name, new MapInfo(name, 0, 0));
        }

        boolean system = "system".equals(group);
        var names = visible.keySet().stream()
                .filter(name -> internal(name) == system)
                .toList();
        var page = names.stream().skip(offset).limit(MapSummary.LIMIT).toList();
        int other = visible.size() - names.size();
        var out = new Json()
                .object()
                .field("complete", info.complete())
                .field("apps", system ? other : names.size())
                .field("system", system ? names.size() : other)
                .field("limit", MapSummary.LIMIT)
                .name("maps")
                .array();
        for (var row : node.compareMaps(page)) {
            var map = visible.get(row.name());
            var stats = row.stats();
            out.object().field("name", row.name());
            if (info.complete()) {
                out.field("entries", map.entries()).field("bytes", map.bytes());
                if (stats != null) {
                    out.field("memoryBytes", stats.memoryBytes())
                            .field("reads", stats.hits() + stats.misses())
                            .field("writes", stats.puts() + stats.removals());
                }
            }
            if (!system) {
                out.field("ttl", row.timeToLive().toString()).name("cache");
                var cache = row.nearCache();
                if (cache == null) out.nullValue();
                else
                    out.object()
                            .field("hits", cache.hits())
                            .field("misses", cache.misses())
                            .end();
            }
            out.end();
        }
        return out.end().end();
    }

    private static boolean internal(String name) {
        return name.startsWith(LegioConfig.RESERVED_MAP_PREFIX);
    }
}
