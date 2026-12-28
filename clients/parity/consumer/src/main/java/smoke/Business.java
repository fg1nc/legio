package smoke;

import io.fginc.legio.api.Legio;
import io.fginc.legio.api.Compute;
import java.util.List;
import io.fginc.legio.api.Codec;
import io.fginc.legio.api.Consistency;
import java.util.Map;
import java.util.Set;
import java.time.Duration;

public final class Business {
    public static void exercise(Legio client) throws Exception {
        var route = client.observe().route("cities", "cross");
        if (route.ownerUuid() == null || route.partition() < 0) throw new AssertionError("Missing route");
        try (var feed = client.watch("cities", "cross")) {
            client.map("cities").put("cross", "event");
            client.map("cities").put("cross", "Python");
            long end = System.nanoTime() + Duration.ofSeconds(10).toNanos();
            while (feed.poll() == null) {
                if (System.nanoTime() > end) throw new AssertionError("No map event");
            }
        }
        var listing=client.observe().page("cities", io.fginc.legio.api.Observation.MapKind.PARTITIONED,
                io.fginc.legio.api.Observation.Columns.ENTRIES,"cross",0,10);
        if (!listing.rows().contains(new io.fginc.legio.api.Observation.MapRow("cross","Python"))) {
            throw new AssertionError("Missing portable map description");
        }
        var plan = new Compute.Query("cities", "__key = 'cross'", List.of("this"), null, null, null);
        var page = client.compute().query(plan, null, 1);
        if (!"Python".equals(page.rows().getFirst().values().getFirst().value())) {
            throw new AssertionError("Unexpected projection");
        }
        var ids = client.map("ids", Codec.INTEGER, Codec.LONG, Consistency.AVAILABLE);
        if (!ids.replace(-7, Long.MIN_VALUE, Long.MAX_VALUE) || ids.putIfAbsent(-7, 0L)) {
            throw new AssertionError("Mismatched integer codecs");
        }
        var batch = Map.of(3, 5L, 7, 11L);
        ids.putAll(batch);
        if (!ids.getAll(Set.of(3, 7, 19)).equals(batch)
                || ids.page(null, 2).items().size() != 2
                || !ids.removeAll(batch.keySet()).equals(batch)
                || !ids.remove(-7, Long.MAX_VALUE)) {
            throw new AssertionError("Unexpected batch or conditional result");
        }
        ids.put(-7, Long.MAX_VALUE);
        var map = client.map("cities");
        if (!"Python".equals(map.put("cross", "", Duration.ZERO))
                || !"".equals(map.put("cross", "Paris\n"))
                || !map.containsKey("cross")
                || !"Paris\n".equals(map.remove("cross"))
                || map.get("cross") != null
                || map.put("cross", "Java") != null) {
            throw new AssertionError("Unexpected entry result");
        }
    }
}
