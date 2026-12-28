package io.fginc.legio.internal.partition;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.function.IntConsumer;

/**
 * What a member passes along with a copy of a partition ({@link PartitionMessages.Copy}, {@link
 * PartitionMessages.HandOff}), for a service above the partitions: opaque items the receiver
 * adopts before it serves the partition. The map events use it to give a new primary the
 * subscriptions it must queue events for from its first change on; the maps, the writes the
 * partition already applied. Several services pass theirs together ({@link #of}).
 */
public interface Handover {

    /** An opaque item. Only items needing confirmation are repeated on the last chunk. */
    record Payload(byte[] bytes, boolean confirm) {}

    /** Passes nothing. */
    Handover NONE = new Handover() {
        @Override
        public List<Payload> export(int partition) {
            return List.of();
        }

        @Override
        public AfterMerge adopt(int partition, List<byte[]> items) {
            return AfterMerge.NONE;
        }
    };

    /**
     * The items to pass with a copy of {@code partition}; called with no lock held or with the lock
     * of that partition only.
     */
    List<Payload> export(int partition);

    /** Called under the partition lock after a chunk is merged, before another operation can see it. */
    @FunctionalInterface
    interface AfterMerge {
        AfterMerge NONE = complete -> {};

        /** Only the last chunk of a copy without missing entries confirms its receipts. */
        void merged(boolean complete);
    }

    /** Takes items before merging, with no lock held. Returns the work to do under the lock after merging. */
    AfterMerge adopt(int partition, List<byte[]> items);

    /**
     * This member serves {@code partition} as primary and its copy changed outside the changes it
     * numbers: it just claimed the partition under a new epoch (before any change of that epoch),
     * or it merged entries from another copy (a member handing its copy over, the comparison of
     * copies, a read repair). Called with the partition lock held.
     */
    default void rewritten(int partition) {}

    /**
     * The handovers of several services passed together: each item is marked with the position of
     * its handover in {@code parts}, and goes back to that one only. Every part hears of each
     * {@link #rewritten} partition.
     */
    static Handover of(Handover... parts) {
        List<Handover> all = List.of(parts);
        if (all.size() > Byte.MAX_VALUE) throw new IllegalArgumentException("Too many handovers: " + all.size());
        return new Handover() {
            @Override
            public List<Payload> export(int partition) {
                List<Payload> items = new ArrayList<>();
                for (int i = 0; i < all.size(); i++) {
                    for (Payload item : all.get(i).export(partition)) {
                        byte[] bytes = item.bytes();
                        byte[] marked = new byte[bytes.length + 1];
                        marked[0] = (byte) i;
                        System.arraycopy(bytes, 0, marked, 1, bytes.length);
                        items.add(new Payload(marked, item.confirm()));
                    }
                }
                return items;
            }

            @Override
            public AfterMerge adopt(int partition, List<byte[]> items) {
                if (items.isEmpty()) return AfterMerge.NONE;
                List<List<byte[]>> byPart = new ArrayList<>();
                for (int i = 0; i < all.size(); i++) byPart.add(new ArrayList<>());
                for (byte[] item : items) {
                    // from a member of another version, or damaged: no service would read it
                    if (item.length == 0 || item[0] < 0 || item[0] >= all.size()) continue;
                    byPart.get(item[0]).add(Arrays.copyOfRange(item, 1, item.length));
                }
                List<AfterMerge> actions = new ArrayList<>();
                for (int i = 0; i < all.size(); i++) {
                    if (!byPart.get(i).isEmpty()) actions.add(all.get(i).adopt(partition, byPart.get(i)));
                }
                return complete -> actions.forEach(action -> action.merged(complete));
            }

            @Override
            public void rewritten(int partition) {
                for (Handover part : all) part.rewritten(partition);
            }
        };
    }

    /** A handover that passes nothing and hears of each {@link #rewritten} partition. */
    static Handover rewriting(IntConsumer rewritten) {
        return new Handover() {
            @Override
            public List<Payload> export(int partition) {
                return List.of();
            }

            @Override
            public AfterMerge adopt(int partition, List<byte[]> items) {
                return AfterMerge.NONE;
            }

            @Override
            public void rewritten(int partition) {
                rewritten.accept(partition);
            }
        };
    }
}
