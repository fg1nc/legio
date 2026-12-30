package io.fginc.legio.compute;

import io.fginc.legio.ClusterJobs.Status;
import io.fginc.legio.MemberContext;
import io.fginc.legio.spi.Serializer;
import java.util.ArrayList;
import java.util.List;

/**
 * The last runs of a recurring registration, oldest first. They travel in the result field of its record, which
 * is {@code null} until the first run.
 */
record Runs(List<Slot> slots) {
    /** Runs kept by registration. */
    static final int KEPT = 10;
    /** Longest serialized value kept for a run, in bytes: each run rewrites the whole record. */
    static final int VALUE = 4 * 1024;
    /** Longest error kept for a run, in characters. */
    static final int ERROR = 1000;

    private static final Serializer FORMAT = MemberContext.systemFormat();

    /** One run. {@code ended} is zero while it is in progress, {@code started} when nobody recorded it. */
    record Slot(
            long attempt,
            long due,
            long started,
            long ended,
            String member,
            byte[] value,
            boolean omitted,
            String error) {}

    static Runs read(byte[] kept) {
        return kept == null ? new Runs(List.of()) : (Runs) FORMAT.fromBytes(kept);
    }

    byte[] bytes() {
        return FORMAT.toBytes(this);
    }

    /** Adds the run of {@code claim}, which starts now. */
    Runs started(Status claim, long now) {
        return with(claim, new Slot(claim.attempts(), claim.dueMillis(), now, 0, claim.owner(), null, false, null));
    }

    /** Takes out the run of {@code claim}, which could not start. */
    Runs withdrawn(Status claim) {
        return with(claim, null);
    }

    /** Ends the run of {@code claim}. A record written without its runs gets this one, its start unknown. */
    Runs ended(Status claim, byte[] value, String error, long now) {
        long started = slots.isEmpty() || slots.getLast().attempt() != claim.attempts()
                ? 0
                : slots.getLast().started();
        boolean omitted = value != null && value.length > VALUE;
        String kept = error == null || error.length() <= ERROR ? error : error.substring(0, ERROR);
        return with(
                claim,
                new Slot(
                        claim.attempts(),
                        claim.dueMillis(),
                        started,
                        now,
                        claim.owner(),
                        omitted ? null : value,
                        omitted,
                        kept));
    }

    /** Replaces the run of {@code claim}, always the last one, and forgets the oldest beyond {@link #KEPT}. */
    private Runs with(Status claim, Slot slot) {
        var next = new ArrayList<>(slots);
        if (!next.isEmpty() && next.getLast().attempt() == claim.attempts()) next.removeLast();
        if (slot != null) next.add(slot);
        return new Runs(List.copyOf(next.size() > KEPT ? next.subList(next.size() - KEPT, next.size()) : next));
    }
}
