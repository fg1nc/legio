package io.fginc.legio.internal.data;

import io.fginc.legio.Member;
import io.fginc.legio.internal.cluster.Membership;
import io.fginc.legio.internal.data.DataMessages.BlockCounts;
import io.fginc.legio.internal.data.DataMessages.BlockCountsQuery;
import io.fginc.legio.internal.net.Messenger;
import io.fginc.legio.internal.partition.PartitionService;
import io.fginc.legio.internal.partition.PartitionTable;
import io.fginc.legio.spi.PartitionStore;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Predicate;

/**
 * How many file blocks of the partitions this node is primary for lack a copy: a copy the table
 * counts as complete may miss a block its store refused, or that it did not receive.
 *
 * <p>Every {@link #PERIOD}, the primary compares its number of blocks in each partition with its
 * backups'. The store keeps these numbers: no block is read, and a member without blocks sends
 * nothing. A block being written is on its primary first, so a gap counts only when two rounds in a
 * row see it, for its smallest size.
 *
 * <p>Numbers, not names, are compared. A backup that keeps a block its primary deleted hides one it
 * lacks in the same partition, and with several backups, blocks missing on different ones count
 * once. The figure is then too low, until anti-entropy aligns the copies.
 */
public final class BlockCopies {

    /** Pause between two rounds. */
    public static final Duration PERIOD = Duration.ofSeconds(2);

    private final int copies;
    private final Membership membership;
    private final PartitionService partitions;
    private final PartitionStore store;
    private final Messenger messenger;
    private final Predicate<String> blockMaps;
    private final AtomicBoolean comparing = new AtomicBoolean();
    private Map<Integer, Integer> last = Map.of(); // written by one round at a time
    private volatile long lacking;

    /**
     * @param backupCount copies each block should have, on top of the primary's
     * @param blockMaps   tells the maps whose entries are file blocks
     */
    public BlockCopies(
            int backupCount,
            Membership membership,
            PartitionService partitions,
            PartitionStore store,
            Messenger messenger,
            Predicate<String> blockMaps) {
        this.copies = backupCount + 1;
        this.membership = membership;
        this.partitions = partitions;
        this.store = store;
        this.messenger = messenger;
        this.blockMaps = blockMaps;
    }

    public void registerHandlers() {
        messenger.register(BlockCounts.TYPE);
        messenger.register(BlockCountsQuery.TYPE, q -> new BlockCounts(counts(q.primary())));
    }

    /** Blocks without all their copies in the partitions this node is primary for, as of the last round. */
    public long lacking() {
        return lacking;
    }

    /** One round; does nothing while the previous one still waits for answers. */
    public void compare() {
        if (!comparing.compareAndSet(false, true)) {
            return;
        }
        CompletableFuture<Void> answered = null;
        try {
            answered = ask();
        } finally {
            if (answered == null) {
                comparing.set(false);
            }
        }
        answered.whenComplete((done, error) -> comparing.set(false));
    }

    private CompletableFuture<Void> ask() {
        PartitionTable table = partitions.table();
        String self = membership.self().uuid();
        // Before the backups are asked: a block stored meanwhile is then not seen as missing there.
        Map<Integer, Integer> own = counts(self);
        Set<Member> backups = new LinkedHashSet<>();
        for (int p : own.keySet()) {
            for (Member m : table.replicas(p)) {
                if (!m.uuid().equals(self)) {
                    backups.add(m);
                }
            }
        }
        Map<String, Map<Integer, Integer>> held = new HashMap<>();
        List<CompletableFuture<Void>> asked = new ArrayList<>();
        for (Member m : backups) {
            asked.add(messenger.request(m.address(), new BlockCountsQuery(self)).handle((answer, error) -> {
                if (answer instanceof BlockCounts counts) {
                    synchronized (held) {
                        held.put(m.uuid(), counts.blocks());
                    }
                }
                return null;
            }));
        }
        return CompletableFuture.allOf(asked.toArray(CompletableFuture[]::new)).thenAccept(done -> {
            synchronized (held) {
                settle(gaps(own, table, held, copies));
            }
        });
    }

    /**
     * Blocks lacking a copy, by partition.
     *
     * @param own  blocks of the partitions this node is primary for
     * @param held the same on the backups that answered, by uuid; one that did not is no evidence of a gap
     */
    static Map<Integer, Integer> gaps(
            Map<Integer, Integer> own, PartitionTable table, Map<String, Map<Integer, Integer>> held, int copies) {
        Map<Integer, Integer> gaps = new HashMap<>();
        own.forEach((p, blocks) -> {
            List<Member> replicas = table.replicas(p);
            int gap = 0;
            if (replicas.size() < copies) {
                gap = blocks; // too few members: none has all its copies
            } else {
                for (Member m : replicas) {
                    Map<Integer, Integer> there = held.get(m.uuid());
                    if (there != null) {
                        gap = Math.max(gap, blocks - there.getOrDefault(p, 0));
                    }
                }
            }
            if (gap > 0) {
                gaps.put(p, gap);
            }
        });
        return gaps;
    }

    /** Keeps what this round and the previous one both saw. */
    void settle(Map<Integer, Integer> gaps) {
        long both = 0;
        for (Map.Entry<Integer, Integer> gap : gaps.entrySet()) {
            both += Math.min(gap.getValue(), last.getOrDefault(gap.getKey(), 0));
        }
        last = gaps;
        lacking = both;
    }

    /** Blocks held here in the partitions whose primary is {@code primary}; those without any are left out. */
    private Map<Integer, Integer> counts(String primary) {
        PartitionTable table = partitions.table();
        Map<Integer, Integer> counts = new HashMap<>();
        for (int p = 0; p < table.partitionCount(); p++) {
            Member m = table.primary(p);
            if (m == null || !m.uuid().equals(primary)) {
                continue;
            }
            int partition = p;
            int blocks = partitions.withLock(p, () -> {
                int sum = 0;
                for (String map : store.maps(partition)) {
                    if (blockMaps.test(map)) {
                        sum += store.liveCount(partition, map);
                    }
                }
                return sum;
            });
            if (blocks > 0) {
                counts.put(p, blocks);
            }
        }
        return counts;
    }
}
