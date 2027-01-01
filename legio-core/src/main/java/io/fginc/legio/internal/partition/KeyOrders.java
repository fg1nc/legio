package io.fginc.legio.internal.partition;

import io.fginc.legio.spi.Clock;
import io.fginc.legio.spi.PartitionStore;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Iterator;
import java.util.List;
import java.util.TreeSet;
import java.util.concurrent.ConcurrentHashMap;

/**
 * The live keys of a map in a partition, in the order of their bytes, while somebody reads the map in
 * that order. A store has no order, so the smallest keys after a cursor cost a pass over the whole map:
 * one pass builds the order, and each page then reads its own keys only.
 *
 * <p>An order is built by the first read that needs it, {@link #STEP} entries at a time so that the
 * caller can let go of the partition lock in between, and dropped once read to the end or left unread for
 * {@link #IDLE_NANOS}. Meanwhile {@link TrackedStore}, which sees every change of the partition, keeps it
 * exact: a key written after the build started is there, whoever reads. A map nobody pages costs one
 * test per write and no memory.
 *
 * <p>Locking: every method about one partition is called under that partition's lock, as the store's;
 * {@link #dropIdle} needs none.
 */
public final class KeyOrders {

    /** Most entries read from the store at once. */
    public static final int STEP = 1_000;

    /** A reader slower than this pays a pass per page again, at most one every that long. */
    static final long IDLE_NANOS = 10_000_000_000L;

    /** Passes cut in steps before one in a single call. */
    private static final int CUT_PASSES = 3;

    private record Place(int partition, String map) {}

    private static final class Order {
        final TreeSet<byte[]> keys = new TreeSet<>(Arrays::compareUnsigned);
        /** Where the pass goes on ({@link PartitionStore#forEachVersion(int, String, long, int, java.util.function.Consumer)}). */
        long cursor;

        int passes;
        boolean complete;
        volatile long usedAt;

        Order(long now) {
            usedAt = now;
        }
    }

    private final PartitionStore store;
    private final ConcurrentHashMap<Place, Order> orders = new ConcurrentHashMap<>();

    KeyOrders(PartitionStore store) {
        this.store = store;
    }

    /**
     * The first {@code limit} live keys after {@code after} ({@code null}: from the first one), fewer at
     * the end of the map. {@code null} while the order is being built: let go of the partition lock, then
     * call again. An entry can have expired, or be gone when its turn comes.
     *
     * @param now {@link Clock#nanos()}
     */
    public List<byte[]> keysAfter(int partition, String map, byte[] after, int limit, long now) {
        Order order = orders.computeIfAbsent(new Place(partition, map), place -> new Order(now));
        order.usedAt = now;
        if (!order.complete && !build(partition, map, order)) {
            return null;
        }
        List<byte[]> next = new ArrayList<>(Math.min(limit, order.keys.size()));
        Iterator<byte[]> keys = (after == null ? order.keys : order.keys.tailSet(after, false)).iterator();
        while (next.size() < limit && keys.hasNext()) {
            next.add(keys.next());
        }
        return next;
    }

    /**
     * One more step of the pass; whether the order is complete. A store may miss unchanged entries when
     * it moves them between two steps (an index that grows): the count tells, and the pass starts again.
     */
    private boolean build(int partition, String map, Order order) {
        boolean cut = order.passes < CUT_PASSES;
        order.cursor = store.forEachVersion(partition, map, order.cursor, cut ? STEP : Integer.MAX_VALUE, v -> {
            if (!v.removed()) order.keys.add(v.key());
        });
        if (order.cursor == 0) {
            order.passes++;
            order.complete = !cut || order.keys.size() == store.liveCount(partition, map);
        }
        return order.complete;
    }

    /** Frees the order of a map: read to the end, or its entries dropped all at once. */
    public void drop(int partition, String map) {
        if (!orders.isEmpty()) orders.remove(new Place(partition, map));
    }

    /** Frees the orders of a partition. */
    void drop(int partition) {
        if (!orders.isEmpty()) orders.keySet().removeIf(place -> place.partition == partition);
    }

    /** Frees the orders whose reader went away. */
    public void dropIdle(long now) {
        orders.values().removeIf(order -> now - order.usedAt > IDLE_NANOS);
    }

    /** The store now holds {@code key}, live or not. */
    void changed(int partition, String map, byte[] key, boolean live) {
        if (orders.isEmpty()) return;
        Order order = orders.get(new Place(partition, map));
        if (order == null) return;
        if (live) {
            order.keys.add(key);
        } else {
            order.keys.remove(key);
        }
    }

    /** Orders held now. */
    int size() {
        return orders.size();
    }
}
