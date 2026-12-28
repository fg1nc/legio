package io.fginc.legio.batch;

import io.fginc.legio.api.LegioException;
import io.fginc.legio.coordination.Mandates;
import io.fginc.legio.coordination.Mandates.Entry;
import io.fginc.legio.engine.Codec;
import io.fginc.legio.spi.ConsensusGroup;
import java.util.Arrays;
import java.util.function.Supplier;
import java.util.function.ToLongFunction;

/// A root describes a contiguous, committed prefix. A new attempt keeps the
/// prefix but changes the nonce, even if it runs on the very same member.
///
/// @param idle attempts since the last segment, counting this one. The count outlives the processes, so that
///     a function that kills its members does not start again without end
record Manifest(long next, String head, String attempt, int idle, Counts counts) {
    static final int MAX_IDLE = 10;

    /// What the committed prefix cost.
    ///
    /// @param attempts attempts so far, on any member
    /// @param failed indices of the prefix whose computation threw
    /// @param redone indices computed again after an interruption, at most
    /// @param savedAt when the last segment was committed, in epoch milliseconds, or 0
    record Counts(long attempts, long failed, long redone, long savedAt) {
        static final Counts NONE = new Counts(0, 0, 0, 0);
    }

    static Manifest first(Plan plan) {
        return new Manifest(plan.start(), "", "", 0, Counts.NONE);
    }

    /// The same prefix, with every attempt allowed again.
    Manifest renewed() {
        return new Manifest(next, head, "", 0, counts);
    }

    byte[] encode() {
        return Codec.encode(out -> {
            out.writeLong(next);
            out.writeUTF(head);
            out.writeUTF(attempt);
            out.writeInt(idle);
            out.writeLong(counts.attempts());
            out.writeLong(counts.failed());
            out.writeLong(counts.redone());
            out.writeLong(counts.savedAt());
        });
    }

    static Manifest of(Entry entry) {
        return decode(entry.checkpoint());
    }

    static Manifest decode(byte[] bytes) {
        return Codec.decodeExact(
                bytes,
                in -> new Manifest(
                        in.readLong(),
                        in.readUTF(),
                        in.readUTF(),
                        in.readInt(),
                        new Counts(in.readLong(), in.readLong(), in.readLong(), in.readLong())));
    }

    /// @param accepted digest of the plan this record must hold, or null when the first attempt creates it
    /// @param redone what this attempt computes again, given the one it replaces
    static Entry acquire(
            Mandates registry, String id, long start, String nonce, String accepted, ToLongFunction<Manifest> redone)
            throws InterruptedException {
        return acquire(registry, id, start, nonce, accepted, redone, null);
    }

    /// Starts again after a worker was lost, unless another attempt took over.
    static Entry retry(Mandates registry, Entry lost, String nonce, String accepted, ToLongFunction<Manifest> redone)
            throws InterruptedException {
        return acquire(registry, lost.id(), of(lost).next(), nonce, accepted, redone, of(lost).attempt());
    }

    /// @param current nonce of the attempt this one replaces, or null to replace any
    private static Entry acquire(
            Mandates registry,
            String id,
            long start,
            String nonce,
            String accepted,
            ToLongFunction<Manifest> redone,
            String current)
            throws InterruptedException {
        var previous = available(() -> registry.read(id));
        if (accepted != null
                && (previous == null
                        || !Catalog.Acceptance.decode(previous.plan()).digest().equals(accepted))) {
            throw new MissingArtifactException("decision " + id, "is missing from the registry");
        }
        var prefix = previous == null ? new Manifest(start, "", "", 0, Counts.NONE) : of(previous);
        if (current != null && (previous == null || !prefix.attempt().equals(current))) throw superseded();
        if (previous != null && !previous.active()) return previous;
        if (prefix.idle() >= MAX_IDLE) {
            throw new IllegalStateException(MAX_IDLE + " attempts in a row ended without a new segment after index "
                    + prefix.next() + ". Find what stops the members, remove the job, then send the same request");
        }
        var former = prefix.counts();
        // The first attempt computes nothing again.
        long again = former.attempts() == 0 ? 0 : redone.applyAsLong(prefix);
        var counts = new Counts(former.attempts() + 1, former.failed(), former.redone() + again, former.savedAt());
        var root = new Manifest(prefix.next(), prefix.head(), nonce, prefix.idle() + 1, counts);
        byte[] bytes = root.encode();
        return decide(
                registry,
                id,
                previous,
                bytes,
                () -> previous == null ? registry.create(id, id, bytes) : registry.claim(previous, bytes));
    }

    /// @param failed indices of this segment whose computation threw
    /// @param now epoch milliseconds
    static Entry publish(Mandates registry, Entry previous, long next, String head, boolean done, long failed, long now)
            throws InterruptedException {
        var root = of(previous);
        if (next <= root.next() || head.isEmpty()) throw new IllegalArgumentException("Empty segment");
        var former = root.counts();
        var counts = new Counts(former.attempts(), former.failed() + failed, former.redone(), now);
        byte[] bytes = new Manifest(next, head, root.attempt(), 0, counts).encode();
        return decide(registry, previous.id(), previous, bytes, () -> registry.publish(previous, bytes, done));
    }

    /// Ends a batch restored with all its segments.
    static Entry close(Mandates registry, Entry previous) throws InterruptedException {
        byte[] bytes = previous.checkpoint();
        return decide(registry, previous.id(), previous, bytes, () -> registry.publish(previous, bytes, true));
    }

    private static IllegalStateException superseded() {
        return new IllegalStateException("Superseded batch mandate");
    }

    static void verify(Mandates registry, Entry expected) throws InterruptedException {
        var current = available(() -> registry.read(expected.id()));
        if (current == null || !current.active() || current.revision() != expected.revision()) {
            throw superseded();
        }
    }

    private static Entry decide(Mandates registry, String id, Entry previous, byte[] bytes, Supplier<Entry> write)
            throws InterruptedException {
        long revision = previous == null ? 0 : previous.revision();
        while (true) {
            Batch.checkInterrupted();
            boolean unknown = false;
            try {
                var result = write.get();
                if (result != null) return result;
            } catch (LegioException unavailable) {
                unknown = true;
                pause(unavailable);
            }
            // The acknowledgement may have been lost. Only our exact proposal
            // at the expected revision authorizes further work.
            var seen = available(() -> registry.read(id));
            if (unknown && seen == null && previous == null) continue;
            if (unknown && seen != null && seen.revision() == revision) continue;
            if (seen != null && seen.revision() == revision + 1 && Arrays.equals(bytes, seen.checkpoint())) {
                return seen;
            }
            throw superseded();
        }
    }

    private static Entry available(Supplier<Entry> read) throws InterruptedException {
        while (true) {
            Batch.checkInterrupted();
            try {
                return read.get();
            } catch (LegioException unavailable) {
                pause(unavailable);
            }
        }
    }

    private static void pause(LegioException failure) throws InterruptedException {
        if (failure instanceof ConsensusGroup.Refused) throw failure;
        Thread.sleep(100);
    }
}
