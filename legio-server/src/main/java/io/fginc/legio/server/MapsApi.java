package io.fginc.legio.server;

import com.sun.net.httpserver.HttpExchange;
import io.fginc.legio.ClusterInfo;
import io.fginc.legio.EntryDescription;
import io.fginc.legio.LegioConfig;
import io.fginc.legio.LegioMap;
import io.fginc.legio.LegioNode;
import io.fginc.legio.MapInfo;
import io.fginc.legio.api.MapPage;
import io.fginc.legio.reports.Json;
import io.fginc.legio.reports.MapExplorer;
import io.fginc.legio.reports.MapReports;
import io.fginc.legio.reports.Reports;
import java.io.IOException;
import java.util.Comparator;
import java.util.List;
import java.util.Locale;
import java.util.Optional;
import java.util.UUID;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Read-only JSON view of the maps, for the web console and for tools. Values are shown as text
 * ({@link LegioMap#describeEntries()}): this node needs neither the applications' classes nor the
 * keys of encrypted maps, whose values are reported {@code "encrypted":true}.
 *
 * <ul>
 *   <li>{@code GET /api/maps}: {@code {"complete":true,"maps":[{"name":"orders","entries":1010,
 *       "bytes":96973,"system":false}]}}, from {@link LegioNode#clusterInfo()}: maps with at least one
 *       stored entry; {@code system} for the reserved {@code __legio} maps (file trees)</li>
 *   <li>{@code GET /api/maps?…&shared=true}: the same answer from a collection shared by the open pages,
 *       slightly older ({@link SharedClusterInfo})</li>
 *   <li>{@code GET /api/maps?format=names}: readable user maps for completion, one name per line</li>
 *   <li>{@code GET /api/maps/{map}}: {@code {"name":"orders","stats":{"entries":…,"backupEntries":…,
 *       "memoryBytes":…,"hits":…,"misses":…,"hitRatio":0.5,"puts":…,"removals":…,"expirations":…,
 *       "evictions":…}}}, summed over the data members ({@link LegioMap#stats()})</li>
 *   <li>{@code GET /api/maps/{map}/entries?offset=0&limit=50&q=text&cursor=…}: a page of entries
 *       taken in the map's reading order ({@link LegioMap#page}: partition, then stored key) and
 *       sorted by key text within the page, {@code q}
 *       keeping the keys that contain it (case ignored), after skipping {@code offset} of them from
 *       {@code cursor} (default: the start): {@code {"name":…,"total":1010,"matched":1010,"offset":0,
 *       "limit":50,"encrypted":false,"next":"AAAAAwE…","entries":[{"key":"\"A-42\"",
 *       "value":"Order[id=42]","keyBytes":6,"valueBytes":40,"encrypted":false,"error":null,
 *       "truncated":false}]}}; {@code matched} is {@code null} with {@code q} unless the call read
 *       the map from start to end, {@code next} is the cursor of the following page, {@code null} at the end.
 *       {@code limit} at most {@value #MAX_LIMIT}, a value longer than {@value #MAX_TEXT} characters
 *       is cut ({@code truncated}). A call reads the entries it skips and returns, one page at a time,
 *       never the whole map; pass {@code next} as {@code cursor} rather than a large offset.</li>
 *   <li>{@code GET /api/maps/{map}/entry?key=A-42&type=string}: one entry, read on its primary, or
 *       404; {@code type} is {@code string} (default), {@code long}, {@code int} or {@code uuid}.
 *       Counts as a read in the map's statistics, like {@code get}.</li>
 * </ul>
 */
final class MapsApi {

    private static final Logger log = LoggerFactory.getLogger(MapsApi.class);

    /** Largest page of entries. */
    static final int MAX_LIMIT = 500;

    /** Characters of a key or value kept in a page of entries. */
    static final int MAX_TEXT = 2000;

    private static final String PREFIX = "/api/maps";

    private final LegioNode legio;
    private final SharedClusterInfo clusterInfo;

    MapsApi(LegioNode legio, SharedClusterInfo clusterInfo) {
        this.legio = legio;
        this.clusterInfo = clusterInfo;
    }

    void handle(HttpExchange ex) throws IOException {
        if (!Http.readOnly(ex)) {
            return;
        }
        try {
            String rest = ex.getRequestURI().getRawPath().substring(PREFIX.length());
            if (rest.isEmpty() || rest.equals("/")) {
                if ("overview".equals(Http.queryParameter(ex, "details"))) {
                    Http.sendJson(
                            ex,
                            200,
                            MapExplorer.overview(
                                    legio,
                                    clusterInfo.read(ex).info(),
                                    name -> MapAccess.readable(ex, name),
                                    Http.queryParameter(ex, "group"),
                                    Http.queryParameter(ex, "offset")));
                    return;
                }
                ClusterInfo info = clusterInfo.read(ex).info();
                if ("stats".equals(Http.queryParameter(ex, "details"))) {
                    if ("fields".equals(Http.queryParameter(ex, "format"))) {
                        Http.send(
                                ex,
                                200,
                                io.fginc.legio.api.protocol.ObservationWire.encode(io.fginc.legio.MapInspection.catalog(
                                        legio, info, name -> MapAccess.readable(ex, name))));
                        return;
                    }
                    boolean json = !"text".equals(Http.queryParameter(ex, "format"));
                    Http.send(
                            ex,
                            200,
                            MapReports.maps(legio, info, name -> MapAccess.readable(ex, name), json),
                            json ? "application/json" : "text/plain");
                } else if ("names".equals(Http.queryParameter(ex, "format"))) {
                    List<String> names = Reports.mapNames(info, name -> MapAccess.readable(ex, name));
                    Http.send(ex, 200, String.join("\n", names));
                } else {
                    Http.sendJson(ex, 200, list(ex, info));
                }
                return;
            }
            String[] parts = rest.substring(1).split("/", -1);
            String name = Http.decode(parts[0]);
            if (name.isEmpty() || parts.length > 2) {
                Http.sendError(
                        ex, 404, "No such resource: " + ex.getRequestURI().getPath());
                return;
            }
            if (!MapAccess.allow(ex, name, false)) return;
            LegioMap<Object, Object> map = legio.memberMap(name);
            switch (parts.length == 1 ? "" : parts[1]) {
                case "" -> Http.send(ex, 200, MapReports.stats(name, map.stats(), true), "application/json");
                case "entries" -> Http.sendJson(ex, 200, entries(ex, map));
                case "entry" -> entry(ex, map);
                default ->
                    Http.sendError(
                            ex, 404, "No such resource: " + ex.getRequestURI().getPath());
            }
        } catch (IllegalArgumentException e) {
            Http.sendError(ex, 400, e.getMessage());
        } catch (RuntimeException e) {
            log.warn("HTTP {} {} failed", ex.getRequestMethod(), ex.getRequestURI(), e);
            Http.sendError(ex, 500, "Map request failed: see the server log");
        }
    }

    private static Json list(HttpExchange ex, ClusterInfo info) {
        Json json = new Json()
                .object()
                .field("complete", info.complete())
                .name("maps")
                .array();
        for (MapInfo m : info.maps()) {
            if (!MapAccess.readable(ex, m.name())) continue;
            json.object()
                    .field("name", m.name())
                    .field("entries", m.entries())
                    .field("bytes", m.bytes())
                    .field("system", m.name().startsWith(LegioConfig.RESERVED_MAP_PREFIX))
                    .end();
        }
        return json.end().end();
    }

    private static Json entries(HttpExchange ex, LegioMap<?, ?> map) {
        int offset = Http.intParameter(ex, "offset", 0, 0, Integer.MAX_VALUE);
        int limit = Http.intParameter(ex, "limit", 50, 1, MAX_LIMIT);
        String cursor = Http.queryParameter(ex, "cursor");
        String filter = Optional.ofNullable(Http.queryParameter(ex, "q"))
                .map(q -> q.toLowerCase(Locale.ROOT))
                .orElse("");
        var read = MapReports.describeAndCount(
                map,
                cursor == null || cursor.isEmpty() ? null : cursor,
                offset,
                limit,
                e -> filter.isEmpty() || e.key().toLowerCase(Locale.ROOT).contains(filter));
        MapPage<EntryDescription> page = read.page();
        long total = map.size();
        Json json = new Json()
                .object()
                .field("name", map.name())
                .field("total", total)
                .name("matched");
        if (filter.isEmpty()) json.value(total);
        else if (read.matched() >= 0) json.value(read.matched());
        else json.nullValue();
        json.field("offset", offset)
                .field("limit", limit)
                .field("encrypted", page.items().stream().anyMatch(EntryDescription::encrypted))
                .field("next", page.next())
                .name("entries")
                .array();
        page.items().stream()
                .sorted(Comparator.comparing(EntryDescription::key))
                .forEach(e -> entry(json, e, MAX_TEXT));
        return json.end().end();
    }

    private static void entry(HttpExchange ex, LegioMap<Object, Object> map) throws IOException {
        String key = Http.queryParameter(ex, "key");
        if (key == null) {
            throw new IllegalArgumentException("Parameter key is missing");
        }
        Optional<EntryDescription> found = map.describe(key(key, Http.queryParameter(ex, "type")));
        if (found.isEmpty()) {
            Http.sendError(ex, 404, "No entry for this key in map '" + map.name() + "'");
            return;
        }
        Json json = new Json();
        entry(json, found.get(), Integer.MAX_VALUE);
        Http.sendJson(ex, 200, json);
    }

    /** The key typed in the console, as the type the application used. */
    private static Object key(String text, String type) {
        String t = type == null || type.isEmpty() ? "string" : type.toLowerCase(Locale.ROOT);
        try {
            return switch (t) {
                case "string" -> text;
                case "long" -> Long.parseLong(text.trim());
                case "int" -> Integer.parseInt(text.trim());
                case "uuid" -> UUID.fromString(text.trim());
                default -> throw new IllegalArgumentException("type must be string, long, int or uuid: " + type);
            };
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("Not a " + t + ": " + text);
        }
    }

    private static void entry(Json json, EntryDescription e, int maxText) {
        boolean truncated = e.key().length() > maxText || e.value().length() > maxText;
        json.object()
                .field("key", cut(e.key(), maxText))
                .field("value", cut(e.value(), maxText))
                .field("keyBytes", e.keyBytes())
                .field("valueBytes", e.valueBytes())
                .field("encrypted", e.encrypted())
                .field("error", e.error())
                .field("truncated", truncated)
                .end();
    }

    private static String cut(String text, int max) {
        return text.length() <= max ? text : text.substring(0, max) + "…";
    }
}
