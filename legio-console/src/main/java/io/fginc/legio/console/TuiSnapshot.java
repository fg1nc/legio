package io.fginc.legio.console;

import io.fginc.legio.Applications.Application;
import io.fginc.legio.ClusterInfo;
import io.fginc.legio.ClusterState;
import io.fginc.legio.LegioNode;
import io.fginc.legio.MapInfo;
import io.fginc.legio.MapStats;
import io.fginc.legio.collections.api.CollectionCounts;
import io.fginc.legio.reports.Reports;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletionException;
import java.util.concurrent.TimeUnit;

/**
 * What the full-screen console shows at one instant, read through the public API: the cluster view
 * of {@link LegioNode#clusterInfo()} (members and their SWIM state, partitions, migrations, maps), the
 * statistics of each user map, the structures commands named ({@link StructureWatch}) and the
 * deployed applications. Collecting it asks the other members; drawing it ({@link TuiScreen}) does not.
 *
 * @param info the cluster, with the storage of every member that answered in time
 * @param state ACTIVE, FROZEN or PASSIVE
 * @param maps the user maps, in the cluster's order
 * @param queues the number of queues in the cluster
 * @param topics the number of topics in the cluster
 * @param structures the structures commands named, with their current value
 * @param applications the deployed applications
 * @param at when the snapshot was taken
 * @param problem why part of it is missing, or null
 */
record TuiSnapshot(
        ClusterInfo info,
        ClusterState state,
        List<MapRow> maps,
        long queues,
        long topics,
        List<StructureRow> structures,
        List<Application> applications,
        Instant at,
        String problem) {

    /** A user map: entries and bytes from the cluster view, the rest from its statistics (null if unknown). */
    record MapRow(String name, long entries, long bytes, MapStats stats) {}

    /** A watched structure and its value now: the counter, the number of elements, or a problem. */
    record StructureRow(String kind, String name, int capacity, String value) {}

    /** How long a refresh waits for the other members before it shows this node's own view. */
    private static final long TIMEOUT_SECONDS = 2;

    TuiSnapshot {
        maps = List.copyOf(maps);
        structures = List.copyOf(structures);
        applications = List.copyOf(applications);
    }

    /** Reads everything once; a part that fails is left empty and named in {@link #problem}. */
    static TuiSnapshot collect(LegioNode legio, List<StructureWatch.Watched> watched) {
        List<String> problems = new ArrayList<>();
        ClusterInfo info;
        try {
            info = legio.clusterInfo()
                    .orTimeout(TIMEOUT_SECONDS, TimeUnit.SECONDS)
                    .join();
        } catch (RuntimeException e) {
            problems.add("cluster view: " + message(e));
            info = legio.info();
        }
        List<MapRow> maps = new ArrayList<>();
        var counts = CollectionCounts.from(info);
        for (String name : Reports.mapNames(info, n -> true)) {
            MapInfo map = info.maps().stream()
                    .filter(m -> m.name().equals(name))
                    .findFirst()
                    .orElseThrow();
            MapStats stats = null;
            try {
                stats = legio.memberMap(name).stats();
            } catch (RuntimeException e) {
                if (problems.stream().noneMatch(p -> p.startsWith("map statistics"))) {
                    problems.add("map statistics: " + message(e));
                }
            }
            maps.add(new MapRow(name, map.entries(), map.bytes(), stats));
        }
        List<StructureRow> structures = new ArrayList<>();
        for (StructureWatch.Watched w : watched) {
            String value;
            try {
                value = switch (w.kind()) {
                    case "counter" -> Long.toString(legio.counter(w.name()).get());
                    case "set" -> Integer.toString(legio.memberSet(w.name()).size());
                    case "queue" ->
                        Integer.toString(
                                legio.memberQueue(w.name(), w.capacity()).size());
                    default -> "";
                };
            } catch (RuntimeException e) {
                value = "? " + message(e);
            }
            structures.add(new StructureRow(w.kind(), w.name(), w.capacity(), value));
        }
        List<Application> applications = List.of();
        try {
            applications = legio.applications().list();
        } catch (RuntimeException e) {
            problems.add("applications: " + message(e));
        }
        return new TuiSnapshot(
                info,
                legio.clusterState(),
                maps,
                counts.queues(),
                counts.topics(),
                structures,
                applications,
                Instant.now(),
                problems.isEmpty() ? null : String.join("; ", problems));
    }

    private static String message(Throwable e) {
        Throwable cause = e instanceof CompletionException && e.getCause() != null ? e.getCause() : e;
        return cause.getMessage() == null ? cause.getClass().getSimpleName() : cause.getMessage();
    }
}
