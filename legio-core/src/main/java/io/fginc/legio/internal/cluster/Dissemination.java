package io.fginc.legio.internal.cluster;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Membership changes waiting to be piggybacked on probe messages. Each record is sent
 * {@code multiplier × ⌈log₂(n + 1)⌉} times, n being the cluster size when it is sent, which reaches
 * every member with high probability; then it is dropped. The least-sent records go first, so a
 * fresh change (a refutation, a death) leaves with the very next message. A newer record about a
 * member replaces the pending one. Not thread-safe: the owner serializes calls.
 */
final class Dissemination {

    private static final class Pending {
        final MemberRecord record;
        int sent;

        Pending(MemberRecord record) {
            this.record = record;
        }
    }

    private final int multiplier;
    private final Map<String, Pending> pending = new LinkedHashMap<>();

    /** @param multiplier λ in SWIM: higher spreads more surely, with more bytes per message */
    Dissemination(int multiplier) {
        this.multiplier = multiplier;
    }

    void add(MemberRecord record) {
        pending.put(record.uuid(), new Pending(record));
    }

    /** Up to {@code max} records to attach to one message, counted as sent once more. */
    List<MemberRecord> take(int max, int clusterSize) {
        if (pending.isEmpty()) {
            return List.of();
        }
        int limit = transmissions(clusterSize);
        List<Pending> order = new ArrayList<>(pending.values());
        order.sort(Comparator.comparingInt(p -> p.sent));
        List<MemberRecord> taken = new ArrayList<>(Math.min(max, order.size()));
        for (Pending p : order.subList(0, Math.min(max, order.size()))) {
            taken.add(p.record);
            if (++p.sent >= limit) {
                pending.remove(p.record.uuid());
            }
        }
        return taken;
    }

    int size() {
        return pending.size();
    }

    int transmissions(int clusterSize) {
        int log = 32 - Integer.numberOfLeadingZeros(Math.max(1, clusterSize));
        return multiplier * log;
    }
}
