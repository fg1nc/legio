package io.fginc.legio.reports;

import io.fginc.legio.*;
import io.fginc.legio.api.MapPage;
import io.fginc.legio.api.Observation.Columns;
import io.fginc.legio.operations.MapLines;
import java.util.Map;
import java.util.function.Predicate;

/** Terminal and HTTP representations of the portable map views. */
public final class MapReports {
    private MapReports() {}

    public static String maps(LegioNode node, ClusterInfo info, Predicate<String> readable, boolean json) {
        return MapLines.maps(MapInspection.catalog(node, info, readable), json);
    }

    public static String stats(String name, MapStats stats, boolean json) {
        return MapLines.stats(name, stats, json);
    }

    public static String page(Map<?, ?> map, boolean keys, String filter, int offset, int limit, boolean json) {
        return MapLines.page(
                MapInspection.page(map, keys ? Columns.KEYS : Columns.ENTRIES, filter, offset, limit), json);
    }
    /**
     * Up to {@code limit} entries of a partitioned map that {@code filter} keeps, after skipping the
     * first {@code offset} of them, from {@code cursor} ({@code null}: the start): {@link
     * LegioMap#describePage} read on, page after page, holding one page at a time. Skipping reads
     * the skipped entries: a cursor ({@link MapPage#next()}) costs nothing.
     */
    public static MapPage<EntryDescription> describe(
            LegioMap<?, ?> map, String cursor, int offset, int limit, Predicate<EntryDescription> filter) {
        return describeAndCount(map, cursor, offset, limit, filter).page();
    }

    /** The requested page and the number of matches, or -1 if the scan did not cover the whole map. */
    public record DescribedPage(MapPage<EntryDescription> page, long matched) {}

    /** Like {@link #describe}, counting only the matches actually seen while skipping and reading. */
    public static DescribedPage describeAndCount(
            LegioMap<?, ?> map, String cursor, int offset, int limit, Predicate<EntryDescription> filter) {

        var read = MapInspection.describeAndCount(map, cursor, offset, limit, filter);
        return new DescribedPage(read.page(), read.matched());
    }
}
