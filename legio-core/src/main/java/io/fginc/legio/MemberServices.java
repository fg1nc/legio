package io.fginc.legio;

import io.fginc.legio.api.Administration;
import io.fginc.legio.api.LegioException;
import io.fginc.legio.api.Observation;
import io.fginc.legio.api.TextEntries;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;

record MemberServices(LegioNode node) implements Observation, Administration {
    private static <T> T await(CompletableFuture<T> value) throws InterruptedException {
        try {
            return value.get();
        } catch (ExecutionException e) {
            if (e.getCause() instanceof RuntimeException failure) throw failure;
            throw new LegioException("Observation failed", e.getCause());
        }
    }

    public Snapshot info() {
        return snapshot(node.info());
    }

    public Snapshot clusterInfo() throws InterruptedException {
        return snapshot(await(node.clusterInfo()));
    }

    private Snapshot snapshot(ClusterInfo v) {
        return new Snapshot(
                v.clusterName(),
                v.version(),
                node.clusterState().name(),
                node.isReady(),
                node.inMaintenance(),
                v.complete(),
                v.partitionCount(),
                v.backupCount(),
                v.partitionsAtRisk(),
                v.blocksAtRisk(),
                v.members().stream().map(MemberServices::member).toList());
    }

    private static MemberView member(MemberInfo m) {
        var member = m.member();
        return new MemberView(
                new Target(member.uuid(), m.generation()),
                member.address().toString(),
                member.lite(),
                m.local(),
                m.state().name(),
                m.primaries(),
                m.backups(),
                m.storage()
                        .map(v -> new Storage(
                                v.entries(), v.bytes(), v.backupEntries(), v.backupBytes(), v.blocks(), v.blockBytes()))
                        .orElse(null));
    }

    public Jvm jvmInfo(Target t) throws InterruptedException {
        var v = await(node.jvmInfo(t.uuid(), t.generation()));
        return new Jvm(
                v.uuid(),
                v.generation(),
                v.sampledAt(),
                v.javaVersion(),
                v.uptimeMs(),
                v.cpuPercent(),
                v.heapUsed(),
                v.heapMax(),
                v.directBytes(),
                v.threads(),
                v.collections(),
                v.collectionMs());
    }

    private Target observer() {
        var uuid = node.localMember().uuid();
        var generation = node.memberGenerations().get(uuid);
        if (generation == null) throw new LegioException("Member generation unavailable");
        return new Target(uuid, generation);
    }

    public Persistence persistence() {
        var v = node.persistence();
        return new Persistence(
                observer(), v.phase().name(), v.awaitedMembers(), v.lostPartitions(), v.lostMembers(), v.deadline());
    }

    public List<String> mapNames() throws InterruptedException {
        return MapInspection.mapNames(
                await(node.clusterInfo().orTimeout(2, java.util.concurrent.TimeUnit.SECONDS)), name -> true);
    }

    public Catalog maps() throws InterruptedException {
        return MapInspection.catalog(node, await(node.clusterInfo()), name -> true);
    }

    public Listing page(String map, MapKind kind, Columns columns, String filter, int offset, int limit) {
        String name = TextEntries.mapName(map);
        return MapInspection.page(
                switch (kind) {
                    case REPLICATED -> node.memberReplicatedMap(name);
                    case PARTITIONED -> node.memberMap(name);
                },
                columns,
                filter,
                offset,
                limit);
    }

    public Health stats(String map) {
        var view = node.memberMap(TextEntries.mapName(map));
        var v = view.stats();
        return new Health(
                observer(),
                view.hasQuorum(),
                v.entries(),
                v.backupEntries(),
                v.memoryBytes(),
                v.hits(),
                v.misses(),
                v.puts(),
                v.removals(),
                v.expirations(),
                v.evictions(),
                v.processorRuns(),
                v.events(),
                v.listeners(),
                v.pendingStoreWrites());
    }

    public Route route(String map, String key) {
        var view = node.memberMap(TextEntries.mapName(map));
        return new Route(
                observer(),
                view.partitionOf(TextEntries.key(key)),
                view.ownerOf(key).map(Member::uuid).orElse(null));
    }

    public List<Index> indexes(String map) {
        return node.indexes(TextEntries.mapName(map)).entrySet().stream()
                .sorted(java.util.Map.Entry.comparingByKey())
                .map(e -> new Index(indexName(e.getKey()), e.getValue().name()))
                .toList();
    }

    private static String indexName(String key) {
        return key.startsWith("@") ? key.substring(1) : key.equals("this") || key.equals("__key") ? key : "java:" + key;
    }

    public void changeIndex(String map, String path, IndexType type) {
        String index = type == null && path.startsWith("java:")
                ? path.substring(5)
                : QuerySupport.require().dataPath(path);
        if (index.isBlank()) throw new IllegalArgumentException("Expected index path");
        node.changeIndex(
                TextEntries.mapName(map), index, type == null ? null : MapConfig.IndexType.valueOf(type.name()));
    }

    public long loadAll(String map) {
        return node.memberMap(TextEntries.mapName(map)).loadAll();
    }

    public void setClusterState(State state) {
        node.setClusterState(ClusterState.valueOf(state.name()));
    }

    public void setAttribute(String key, String value) {
        if (key.isBlank() || key.equals("http.url") || key.startsWith("legio."))
            throw new IllegalArgumentException("Invalid member attribute");
        node.setMemberAttribute(key, Objects.requireNonNull(value));
    }

    public void acceptDataLoss() {
        node.acceptDataLoss();
    }

    public boolean deploy(String id, java.nio.file.Path jar) throws java.io.IOException {
        try (var in = java.nio.file.Files.newInputStream(jar)) {
            return node.applications().deployArchive(id, in);
        }
    }

    public Backup backupMaps(String name) {
        if (name == null) name = BackupInfo.defaultName(java.time.Instant.now());
        return node.backupMaps(name).report(name);
    }

    public Backup restoreMaps(String name, Restore mode) {
        return node.restoreMaps(name, RestoreMode.valueOf(mode.name())).report(name);
    }

    public Maintenance maintenanceStatus() {
        return status(node.maintenanceStatus());
    }

    private Maintenance status(MaintenanceStatus v) {
        return new Maintenance(
                observer(), v.phase().name(), v.partitions(), v.blocks(), v.blockBytes(), v.checkedAt(), v.reason());
    }

    public Plan previewMaintenance(Target t) {
        var p = node.previewMaintenance(t.uuid(), t.generation());
        return new Plan(
                t,
                p.checkedAt(),
                p.destinations().stream()
                        .map(v -> new Destination(
                                v.member().uuid(),
                                v.member().address().toString(),
                                v.copies(),
                                v.primaries(),
                                v.liveBytes(),
                                v.blockBytes(),
                                v.nativeBytes()))
                        .toList(),
                p.reason());
    }

    public Maintenance startMaintenance(Target t) {
        return status(node.startMaintenance(t.uuid(), t.generation()));
    }

    public void resumeMember(Target t) {
        node.resumeMember(t.uuid(), t.generation());
    }

    public void shutdownAfterMaintenance(Target t) {
        node.shutdownAfterMaintenance(t.uuid(), t.generation());
    }
}
