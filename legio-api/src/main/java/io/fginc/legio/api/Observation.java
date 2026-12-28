package io.fginc.legio.api;

import java.io.IOException;
import java.time.Instant;
import java.util.List;

/** A snapshot can be partial. A missing storage sample or owner is represented by null. */
public interface Observation {
    Snapshot info() throws IOException, InterruptedException;

    Snapshot clusterInfo() throws IOException, InterruptedException;

    Jvm jvmInfo(Target member) throws IOException, InterruptedException;

    Persistence persistence() throws IOException, InterruptedException;

    Maintenance maintenanceStatus() throws IOException, InterruptedException;

    /** Visible application maps, excluding system maps. Completion does not fetch counters. */
    List<String> mapNames() throws IOException, InterruptedException;

    Catalog maps() throws IOException, InterruptedException;

    /** Filter descriptions before applying the offset. KEYS never transfers values. */
    Listing page(String map, MapKind kind, Columns columns, String filter, int offset, int limit)
            throws IOException, InterruptedException;

    enum MapKind {
        PARTITIONED,
        REPLICATED
    }

    enum Columns {
        KEYS,
        ENTRIES
    }

    record MapHealth(String name, Health health) {}

    record Catalog(boolean complete, List<MapHealth> maps) {
        public Catalog {
            maps = List.copyOf(maps);
        }
    }

    record MapRow(String key, String value) {}
    /** A null match count indicates a partial filtered scan. */
    record Listing(Long matched, int offset, int limit, boolean more, Columns columns, List<MapRow> rows) {
        public Listing {
            rows = List.copyOf(rows);
            if (offset < 0 || limit < 1 || limit > 500 || rows.size() > limit)
                throw new IllegalArgumentException("Invalid page");
            for (var row : rows) {
                if (row.key() == null || (row.value() == null) != (columns == Columns.KEYS))
                    throw new IllegalArgumentException("Invalid page row");
            }
        }
    }

    Health stats(String map) throws IOException, InterruptedException;

    Route route(String map, String key) throws IOException, InterruptedException;

    List<Index> indexes(String map) throws IOException, InterruptedException;

    record Target(String uuid, long generation) {
        public Target {
            if (uuid.isBlank() || uuid.contains("@")) throw new IllegalArgumentException("Invalid target");
        }
    }

    record MemberView(
            Target target,
            String address,
            boolean lite,
            boolean local,
            String state,
            int primaries,
            int backups,
            Storage storage) {}

    record Storage(long entries, long bytes, long backupEntries, long backupBytes, long blocks, long blockBytes) {}

    record Snapshot(
            String clusterName,
            String version,
            String state,
            boolean ready,
            boolean inMaintenance,
            boolean complete,
            int partitionCount,
            int backupCount,
            int partitionsAtRisk,
            long blocksAtRisk,
            List<MemberView> members) {
        public Snapshot {
            members = List.copyOf(members);
        }

        public Target local() {
            return members.stream()
                    .filter(MemberView::local)
                    .findFirst()
                    .orElseThrow()
                    .target();
        }
    }

    record Jvm(
            String uuid,
            long generation,
            long sampledAt,
            String javaVersion,
            long uptimeMs,
            int cpuPercent,
            long heapUsed,
            long heapMax,
            long directBytes,
            int threads,
            long collections,
            long collectionMs) {}

    record Persistence(
            Target observer,
            String phase,
            List<String> awaitedMembers,
            List<Integer> lostPartitions,
            List<String> lostMembers,
            Instant deadline) {
        public Persistence {
            awaitedMembers = List.copyOf(awaitedMembers);
            lostPartitions = List.copyOf(lostPartitions);
            lostMembers = List.copyOf(lostMembers);
        }
    }

    /** Counters common to local storage samples and portable health snapshots. */
    interface Counters {
        long entries();

        long backupEntries();

        long memoryBytes();

        long hits();

        long misses();

        long puts();

        long removals();

        long expirations();

        long evictions();

        long processorRuns();

        long events();

        long listeners();

        long pendingStoreWrites();

        default double hitRatio() {
            long reads = hits() + misses();
            return reads == 0 ? 0 : (double) hits() / reads;
        }
    }

    record Health(
            Target observer,
            boolean hasQuorum,
            long entries,
            long backupEntries,
            long memoryBytes,
            long hits,
            long misses,
            long puts,
            long removals,
            long expirations,
            long evictions,
            long processorRuns,
            long events,
            long listeners,
            long pendingStoreWrites)
            implements Counters {}

    record Route(Target observer, int partition, String ownerUuid) {}

    record Index(String path, String type) {}

    record Maintenance(
            Target observer,
            String phase,
            int partitions,
            long blocks,
            long blockBytes,
            long checkedAt,
            String reason) {}

    record Destination(
            String uuid,
            String address,
            int copies,
            int primaries,
            long liveBytes,
            long blockBytes,
            long nativeBytes) {}

    record Plan(Target target, long checkedAt, List<Destination> destinations, String reason) {
        public Plan {
            destinations = List.copyOf(destinations);
        }
    }
}
