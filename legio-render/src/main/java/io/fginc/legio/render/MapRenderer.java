package io.fginc.legio.render;

import static io.fginc.legio.operations.ServiceLines.quote;

import io.fginc.legio.api.Observation.*;
import io.fginc.legio.operations.MapLines;
import java.util.stream.Collectors;

/** Render the same typed result for both command launchers and HTTP reports. */
public final class MapRenderer implements MapLines.Renderer {

    @Override
    public String maps(Catalog info, boolean json) {
        if (json)
            return info.maps().stream()
                    .map(item -> stats(item.name(), item.health(), true))
                    .collect(Collectors.joining(",", "{\"complete\":" + info.complete() + ",\"maps\":[", "]}"));
        var text = new StringBuilder("MAP  ENTRIES  BYTES  HITS  MISSES  PUTS  REMOVALS");
        for (var item : info.maps()) {
            String name = item.name();
            var s = item.health();
            text.append("\n%s  %d  %d  %d  %d  %d  %d"
                    .formatted(name, s.entries(), s.memoryBytes(), s.hits(), s.misses(), s.puts(), s.removals()));
        }
        if (!info.complete()) text.append("\n(incomplete cluster view)");
        return text.toString();
    }

    @Override
    public String stats(String name, Counters s, boolean json) {
        double ratio = s.hitRatio();
        if (json)
            return "{\"name\":" + quote(name) + ",\"stats\":{"
                    + "\"entries\":" + s.entries()
                    + ",\"backupEntries\":" + s.backupEntries()
                    + ",\"memoryBytes\":" + s.memoryBytes()
                    + ",\"hits\":" + s.hits()
                    + ",\"misses\":" + s.misses()
                    + ",\"hitRatio\":" + ratio
                    + ",\"puts\":" + s.puts()
                    + ",\"removals\":" + s.removals()
                    + ",\"expirations\":" + s.expirations()
                    + ",\"evictions\":" + s.evictions()
                    + ",\"processorRuns\":" + s.processorRuns()
                    + ",\"events\":" + s.events()
                    + ",\"listeners\":" + s.listeners()
                    + ",\"pendingStoreWrites\":" + s.pendingStoreWrites() + "}}";
        return String.join(
                "\n",
                "entries=" + s.entries(),
                "backupEntries=" + s.backupEntries(),
                "memoryBytes=" + s.memoryBytes(),
                "hits=" + s.hits(),
                "misses=" + s.misses(),
                "hitRatio=" + ratio,
                "puts=" + s.puts(),
                "removals=" + s.removals(),
                "expirations=" + s.expirations(),
                "evictions=" + s.evictions(),
                "processorRuns=" + s.processorRuns(),
                "events=" + s.events(),
                "listeners=" + s.listeners(),
                "pendingStoreWrites=" + s.pendingStoreWrites());
    }

    @Override
    public String page(Listing listing, boolean json) {
        var page = listing.rows();
        boolean keys = listing.columns() == Columns.KEYS;
        if (json) {
            String prefix = "{\"matched\":" + listing.matched() + ",\"offset\":" + listing.offset() + ",\"limit\":"
                    + listing.limit() + (keys ? ",\"keys\":[" : ",\"entries\":[");
            return page.stream()
                    .map(row -> keys
                            ? quote(row.key())
                            : "{\"key\":" + quote(row.key()) + ",\"value\":" + quote(row.value()) + "}")
                    .collect(Collectors.joining(",", prefix, "]}"));
        }
        if (page.isEmpty()) return "(empty)";
        String result = page.stream()
                .map(row -> keys ? row.key() : row.key() + " = " + row.value())
                .collect(Collectors.joining("\n"));
        return listing.more()
                ? result + "\n(next: --offset " + ((long) listing.offset() + listing.limit()) + ")"
                : result;
    }
}
