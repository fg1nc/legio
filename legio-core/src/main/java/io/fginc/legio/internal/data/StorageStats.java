package io.fginc.legio.internal.data;

import io.fginc.legio.Member;
import io.fginc.legio.MemberInfo;
import io.fginc.legio.PartitionInfo;
import io.fginc.legio.internal.cluster.Membership;
import io.fginc.legio.internal.data.DataMessages.MapStorage;
import io.fginc.legio.internal.data.DataMessages.StorageQuery;
import io.fginc.legio.internal.data.DataMessages.StorageReport;
import io.fginc.legio.internal.net.Failure;
import io.fginc.legio.internal.net.Messenger;
import io.fginc.legio.internal.partition.PartitionService;
import io.fginc.legio.internal.partition.PartitionTable;
import io.fginc.legio.spi.PartitionStore;
import java.io.IOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.function.Supplier;

/**
 * What each member stores, by map, for the cluster report: counted here from the local store, and
 * asked to another member with a {@link StorageQuery}.
 *
 * <p>Counting reads the counters the store keeps per map and partition ({@link
 * PartitionStore#liveCount}, {@link PartitionStore#liveBytes}), one partition lock at a time: its
 * cost grows with the number of partitions and maps, not with the entries.
 */
public final class StorageStats {

    private final Membership membership;
    private final PartitionService partitions;
    private final PartitionStore store;
    private final Messenger messenger;
    private final Supplier<MemberInfo.OffHeap> offHeap;
    private final BlockCopies blocks;
    private final MapService service;

    /** {@code offHeap}: the native memory of the off-heap maps now, {@link MemberInfo.OffHeap#NONE} when none. */
    public StorageStats(
            Membership membership,
            PartitionService partitions,
            PartitionStore store,
            Messenger messenger,
            Supplier<MemberInfo.OffHeap> offHeap,
            BlockCopies blocks,
            MapService service) {
        this.service = service;
        this.membership = membership;
        this.partitions = partitions;
        this.store = store;
        this.messenger = messenger;
        this.offHeap = offHeap;
        this.blocks = blocks;
    }

    public void registerHandlers() {
        messenger.register(StorageReport.TYPE);
        messenger.register(StorageQuery.TYPE, q -> local());
    }

    /**
     * What this node stores in the partitions it is a replica of, by map name, and the state and epoch
     * of every copy it holds, the native memory of its off-heap maps, and its file blocks that lack a
     * copy. Data left in a partition this node no longer holds (being handed over) is not counted.
     */
    public StorageReport local() {
        PartitionTable table = partitions.table();
        String self = membership.self().uuid();
        Map<String, long[]> byMap = new TreeMap<>();
        Map<Integer, PartitionInfo.Load> loads = new HashMap<>();
        for (int p = 0; p < table.partitionCount(); p++) {
            if (!table.isReplica(p, self)) {
                continue;
            }
            Member primary = table.primary(p);
            int offset = primary != null && primary.uuid().equals(self) ? 0 : 2;
            int partition = p;
            partitions.withLock(p, () -> {
                long bytes = 0;
                for (String map : store.maps(partition)) {
                    int live = store.liveCount(partition, map);
                    if (live > 0) {
                        long[] counts = byMap.computeIfAbsent(map, m -> new long[4]);
                        counts[offset] += live;
                        long size = store.liveBytes(partition, map);
                        counts[offset + 1] += size;
                        bytes += size;
                    }
                }
                if (offset == 0 && partitions.table() == table) {
                    loads.put(partition, new PartitionInfo.Load(bytes, service.operations(partition)));
                }
            });
        }
        List<MapStorage> maps = new ArrayList<>(byMap.size());
        byMap.forEach((map, c) -> maps.add(new MapStorage(map, c[0], c[1], c[2], c[3])));
        return new StorageReport(maps, partitions.copies(), offHeap.get(), blocks.lacking(), loads);
    }

    /**
     * Asks {@code member} for its {@link #local()} report. Fails when it does not answer within the
     * call timeout, or answers with a failure.
     */
    public CompletableFuture<StorageReport> of(Member member) {
        if (member.uuid().equals(membership.self().uuid())) {
            return CompletableFuture.completedFuture(local());
        }
        return messenger.request(member.address(), new StorageQuery()).thenApply(response -> {
            if (response instanceof StorageReport report) {
                return report;
            }
            String reason = response instanceof Failure f
                    ? f.message()
                    : response.getClass().getSimpleName();
            throw new CompletionException(new IOException(member + " could not report its storage: " + reason));
        });
    }
}
