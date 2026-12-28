package io.fginc.legio;

import io.fginc.legio.api.MapPage;
import io.fginc.legio.api.Observation.*;
import java.util.Comparator;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.function.Predicate;

/** Bounded map inspection shared by member commands and authorized HTTP views. */
public final class MapInspection {
    private MapInspection() {}
    /** User maps in cluster order, one printable name per completion candidate. */
    public static List<String> mapNames(ClusterInfo info, Predicate<String> readable) {
        return info.maps().stream()
                .map(MapInfo::name)
                .filter(name -> !name.startsWith(LegioConfig.RESERVED_MAP_PREFIX))
                .filter(name -> !name.isBlank() && name.codePoints().noneMatch(Character::isISOControl))
                .filter(readable)
                .toList();
    }

    /** Apply grants before collecting any counters. */
    public static Catalog catalog(LegioNode node, ClusterInfo info, Predicate<String> readable) {
        var observer = new MemberServices(node);
        return new Catalog(
                info.complete(),
                mapNames(info, readable).stream()
                        .map(name -> new MapHealth(name, observer.stats(name)))
                        .toList());
    }

    private static MapRow describe(EntryDescription e) {
        var renderer = io.fginc.legio.spi.ValueRenderer.require();
        return new MapRow(
                renderer.display(e.key()),
                e.encrypted() ? "(encrypted)" : e.error() == null ? renderer.display(e.value()) : "(unreadable)");
    }

    /**
     * A filtered page of descriptions sorted by key. Partitioned maps use descriptions so the server needs
     * no application classes, and are read page by page from the members in their reading order
     * ({@link LegioMap#page}): a call reads at most {@code offset + limit} matching entries, never
     * the whole map, and sorts only the page; {@code matched} is {@code null} when a filter
     * did not read the map to its end. Other maps are sorted whole.
     */
    public static Listing page(Map<?, ?> map, Columns columns, String filter, int offset, int limit) {
        if (offset < 0 || limit < 1 || limit > 500) throw new IllegalArgumentException("Invalid page");
        java.util.Objects.requireNonNull(columns);
        String needle = filter.toLowerCase(Locale.ROOT);
        List<MapRow> page;
        long matched;
        boolean more;
        if (map instanceof LegioMap<?, ?> distributed) {
            DescribedPage read = describeAndCount(
                    distributed,
                    null,
                    offset,
                    limit,
                    e -> describe(e).key().toLowerCase(Locale.ROOT).contains(needle));
            page = read.page().items().stream()
                    .map(MapInspection::describe)
                    .sorted(Comparator.comparing(MapRow::key).thenComparing(MapRow::value))
                    .toList();
            more = read.page().hasNext();
            matched = needle.isEmpty() ? distributed.size() : read.matched();
        } else {
            var matches = map.entrySet().stream()
                    .map(e -> new MapRow((String) e.getKey(), (String) e.getValue()))
                    .filter(row -> row.key().toLowerCase(Locale.ROOT).contains(needle))
                    .sorted(Comparator.comparing(MapRow::key).thenComparing(MapRow::value))
                    .toList();
            page = matches.stream().skip(offset).limit(limit).toList();
            matched = matches.size();
            more = matches.size() - offset > limit;
        }

        if (columns == Columns.KEYS)
            page = page.stream().map(row -> new MapRow(row.key(), null)).toList();
        return new Listing(matched < 0 ? null : matched, offset, limit, more, columns, page);
    }

    /** The requested page and the number of matches, or -1 if the scan did not cover the whole map. */
    public record DescribedPage(MapPage<EntryDescription> page, long matched) {}

    /** Count only matches seen while skipping and reading. Never materialize skipped pages. */
    public static DescribedPage describeAndCount(
            LegioMap<?, ?> map, String cursor, int offset, int limit, Predicate<EntryDescription> filter) {
        String at = cursor;
        int skipped = 0;
        while (skipped < offset) {
            MapPage<EntryDescription> part =
                    map.describePage(at, Math.min(offset - skipped, LegioMap.MAX_PAGE), filter);
            skipped += part.items().size();
            at = part.next();
            if (at == null) return new DescribedPage(new MapPage<>(List.of(), null), cursor == null ? skipped : -1);
        }
        MapPage<EntryDescription> page = map.describePage(at, limit, filter);
        long matched = cursor == null && !page.hasNext()
                ? (long) skipped + page.items().size()
                : -1;
        return new DescribedPage(page, matched);
    }
}
