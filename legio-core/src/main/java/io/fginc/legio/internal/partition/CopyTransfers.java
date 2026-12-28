package io.fginc.legio.internal.partition;

import io.fginc.legio.Member;
import io.fginc.legio.internal.net.Ack;
import io.fginc.legio.internal.net.Messenger;
import io.fginc.legio.internal.partition.PartitionMessages.Copy;
import io.fginc.legio.internal.partition.PartitionMessages.Digest;
import io.fginc.legio.internal.partition.PartitionMessages.HandOff;
import io.fginc.legio.internal.partition.PartitionMessages.Leaves;
import io.fginc.legio.internal.partition.PartitionMessages.Pull;
import io.fginc.legio.internal.time.Scheduler;
import io.fginc.legio.spi.EntryVersion;
import io.fginc.legio.spi.Message;
import io.fginc.legio.spi.StoredEntry;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.Deque;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeoutException;
import java.util.function.BooleanSupplier;
import java.util.function.LongSupplier;
import java.util.function.Predicate;
import java.util.function.Supplier;

/**
 * Moves copies of partitions between members in chunks, a few at a time: the pulls of a sync
 * ({@link #pull}) and the pushes of a hand-off ({@link #push}).
 *
 * <ul>
 *   <li><b>Chunks.</b> At most {@link Transfers#CHUNK_BYTES} of entries per message, each with its
 *       own timeout: a large partition takes as many round trips as it needs, and a slow one never
 *       passes for a lost one. The values of a chunk are read when it is composed: a push holds
 *       the versions of the copy, never all its values.</li>
 *   <li><b>A few at a time.</b> At most {@code parallel} transfers run at once on this member, the
 *       others wait their turn: a view change that moves every partition does not take a copy of
 *       all of them at once, nor flood the links.</li>
 *   <li><b>Off the reader thread.</b> Each chunk is merged in a task of the scheduler, never on
 *       the thread that reads the connection, so that other answers from the same member go on.</li>
 *   <li><b>Only what differs.</b> A pull sends the Merkle leaves of the copy it merges into, a push
 *       asks for the receiver's ({@link Digest}): only the ranges that differ travel.</li>
 * </ul>
 *
 * <p>A pull goes on until its last chunk is merged: a chunk that times out is asked again, a
 * refused transfer starts over, as long as the caller still wants it ({@code wanted}: its round is
 * current, its source still a member). A push stops at the first chunk not acknowledged; its
 * caller sends again later.
 */
final class CopyTransfers {

    private static final System.Logger LOG = System.getLogger(CopyTransfers.class.getName());

    /** Longest wait before a failed chunk is asked again. */
    private static final Duration MAX_BACKOFF = Duration.ofSeconds(1);
    /** Failures of one pull after which each further one is logged. */
    private static final int QUIET_FAILURES = 10;

    /** A copy to hand over: its epoch and versions, taken when the push gets its turn. */
    record Outgoing(long epoch, Transfers.Snapshot snapshot) {}

    /** Where a pull merges its chunks. */
    interface Target {
        /** Whether the pull must go on: false abandons it. */
        boolean wanted();

        /** The epoch to send with each request. */
        long epoch();

        /** A new primary must not take its predecessor's copy while the latter is still writing. */
        default boolean forPrimary() {
            return false;
        }

        /** Merges one chunk; called in a task of the scheduler, chunk after chunk. */
        void merge(Copy chunk);
    }

    private final Messenger messenger;
    private final Scheduler scheduler;
    private final Duration chunkTimeout;
    private final int parallel;
    private final LongSupplier ids;
    private final Deque<Runnable> waiting = new ArrayDeque<>();
    private final Predicate<String> present;
    private final Map<CompletableFuture<Boolean>, Wait> pending = new LinkedHashMap<>();
    private int running;

    /** A transfer that waits for {@code peer}, or for its next attempt, as long as {@code wanted}. */
    private record Wait(String peer, BooleanSupplier wanted) {}

    /**
     * @param chunkTimeout how long one chunk is waited for
     * @param parallel     transfers that run at once on this member
     * @param ids          a fresh transfer id at each call, unique in the cluster
     * @param present      whether a peer is still in the current view, including suspected members
     */
    CopyTransfers(
            Messenger messenger,
            Scheduler scheduler,
            Duration chunkTimeout,
            int parallel,
            LongSupplier ids,
            Predicate<String> present) {
        this.messenger = messenger;
        this.scheduler = scheduler;
        this.chunkTimeout = chunkTimeout;
        this.parallel = parallel;
        this.ids = ids;
        this.present = present;
    }

    /** Transfers running, and waiting their turn. */
    synchronized int[] load() {
        return new int[] {running, waiting.size()};
    }

    // --- turns ---------------------------------------------------------------------------------

    private void enqueue(Runnable start) {
        synchronized (this) {
            if (running >= parallel) {
                waiting.add(start);
                return;
            }
            running++;
        }
        start.run();
    }

    private void release() {
        Runnable next;
        synchronized (this) {
            next = waiting.poll();
            if (next == null) {
                running--;
                return;
            }
        }
        scheduler.execute("partition-transfer", next);
    }

    // A transfer holds a turn while waiting for a peer or backing off after a timeout.
    // Either the reply (or timer) or a departure claims that wait, never both. A refusal
    // already gives up its turn before backing off, so it must not be registered here.
    private boolean beginWait(Member peer, CompletableFuture<Boolean> done) {
        return beginWait(peer, done, () -> true);
    }

    private boolean beginWait(Member peer, CompletableFuture<Boolean> done, BooleanSupplier wanted) {
        synchronized (this) {
            if (done.isDone()) return false;
            if (present.test(peer.uuid())) {
                pending.put(done, new Wait(peer.uuid(), wanted));
                return true;
            }
        }
        done.complete(false);
        return false;
    }

    private synchronized boolean resume(CompletableFuture<Boolean> done) {
        return pending.remove(done) != null;
    }

    /** Abandon waits for departed members after installing a view. Late replies cannot resume them. */
    void cancelDeparted() {
        cancel(wait -> !present.test(wait.peer()));
    }

    /**
     * Abandon the pulls their target no longer wants, without waiting for their answer or their next
     * attempt: their turns go to the transfers that wait. Late replies cannot resume them.
     */
    void cancelUnwanted() {
        cancel(wait -> !wait.wanted().getAsBoolean());
    }

    private void cancel(Predicate<Wait> which) {
        Map<CompletableFuture<Boolean>, Wait> waits;
        synchronized (this) {
            waits = new LinkedHashMap<>(pending);
        }
        // Outside the lock: a target may take the lock of its partition, whose holder may start a pull.
        List<CompletableFuture<Boolean>> cancelled = waits.entrySet().stream()
                .filter(entry -> which.test(entry.getValue()))
                .map(Map.Entry::getKey)
                .filter(this::resume)
                .toList();
        // Completion can acquire partition locks or start another transfer.
        if (!cancelled.isEmpty()) {
            scheduler.execute("partition-cancel", () -> cancelled.forEach(done -> done.complete(false)));
        }
    }

    // --- pulls ---------------------------------------------------------------------------------

    /**
     * Pulls {@code source}'s copy of {@code partition} into {@code target}, chunk by chunk.
     * Completes with true once the last chunk is merged, false when the target no longer wants it.
     *
     * @param leaves the Merkle leaves of the target's copy, so that only the differing ranges
     *               travel; empty for everything
     */
    CompletableFuture<Boolean> pull(Member source, int partition, byte[] leaves, Target target) {
        CompletableFuture<Boolean> done = new CompletableFuture<>();
        enqueue(() -> new PullRun(source, partition, leaves, target, done).start());
        done.whenComplete((r, e) -> release());
        return done;
    }

    /** One pull, chunk after chunk. */
    private final class PullRun {
        private final Member source;
        private final int partition;
        private final byte[] leaves;
        private final Target target;
        private final CompletableFuture<Boolean> done;
        private long transfer;
        private int seq;
        private int failures;
        private Duration timeout = chunkTimeout;

        PullRun(Member source, int partition, byte[] leaves, Target target, CompletableFuture<Boolean> done) {
            this.source = source;
            this.partition = partition;
            this.leaves = leaves;
            this.target = target;
            this.done = done;
        }

        void start() {
            transfer = ids.getAsLong();
            seq = 0;
            ask();
        }

        private void ask() {
            if (!target.wanted()) {
                done.complete(false);
                return;
            }
            Pull request = new Pull(
                    partition, target.epoch(), transfer, seq, seq == 0 ? leaves : new byte[0], target.forPrimary());
            if (!beginWait(source, done, target::wanted)) return;
            messenger.request(source.address(), request, timeout).whenComplete((response, error) -> {
                if (!resume(done)) return;
                if (response instanceof Copy chunk && chunk.partition() == partition) {
                    scheduler.execute("partition-merge", () -> merged(chunk));
                } else {
                    failed(response, error);
                }
            });
        }

        private void merged(Copy chunk) {
            if (!target.wanted()) {
                done.complete(false);
                return;
            }
            try {
                target.merge(chunk);
            } catch (RuntimeException e) {
                done.completeExceptionally(e);
                return;
            }
            failures = 0;
            if (chunk.last()) {
                done.complete(true);
                return;
            }
            seq++;
            ask();
        }

        private void failed(Message response, Throwable error) {
            failures++;
            Object why = error != null ? error : response;
            if (failures >= QUIET_FAILURES) {
                LOG.log(
                        System.Logger.Level.WARNING,
                        () -> source + " did not give chunk " + seq + " of its copy of partition " + partition + " ("
                                + failures + " failures in a row, the copy waits for it): " + why);
            } else {
                LOG.log(
                        System.Logger.Level.DEBUG,
                        () -> source + " did not give chunk " + seq + " of its copy of partition " + partition + ": "
                                + (why == null ? "unknown" : why.getClass().getSimpleName()));
            }
            // A timeout may only be a slow answer: the same chunk again. A refusal: the source does
            // not know the transfer (it restarted, or forgot it), or cannot give a copy yet.
            boolean sameAgain = error != null && rootCause(error) instanceof TimeoutException;
            long backoff = Math.min(MAX_BACKOFF.toMillis(), 50L << Math.min(failures, 5));
            if (sameAgain) {
                // Concurrent copies can queue several chunks on one link. Repeating the
                // original deadline keeps adding duplicates faster than the link drains.
                // Allow one full call timeout for the retry and the rest of this pull.
                timeout = chunkTimeout.multipliedBy(2);
                if (!beginWait(source, done, target::wanted)) return;
                scheduler.schedule(Duration.ofMillis(backoff), () -> {
                    if (resume(done)) ask();
                });
            } else {
                // A refused transfer starts over. Give its turn to another partition while
                // waiting: even a whole queue of primaries waiting for a view change must
                // leave room for backups, hand-offs and transfers from other members.
                release();
                scheduler.schedule(Duration.ofMillis(backoff), () -> enqueue(this::start));
            }
        }
    }

    private static Throwable rootCause(Throwable error) {
        Throwable cause = error;
        while (cause.getCause() != null && cause.getCause() != cause) {
            cause = cause.getCause();
        }
        return cause;
    }

    // --- pushes --------------------------------------------------------------------------------

    /**
     * Restoring a partition has one deadline, including the queue and all chunks. Unlike a
     * background hand-off, a restore does not get another round if an acknowledgement is slow.
     */
    CompletableFuture<Boolean> restore(Member target, int partition, Outgoing copy, Duration timeout) {
        CompletableFuture<Boolean> done = new CompletableFuture<>();
        var deadline = scheduler.schedule(timeout, () -> done.complete(false));
        done.whenComplete((r, e) -> deadline.cancel());
        enqueue(() -> {
            // Acquire the turn before registering its release. The deadline may already have passed.
            done.whenComplete((r, e) -> {
                resume(done);
                release();
            });
            if (done.isDone()) return;
            Transfers.Snapshot snapshot = copy.snapshot();
            send(target, partition, copy.epoch(), snapshot, snapshot.versions(), ids.getAsLong(), 0, 0, done, timeout);
        });
        return done;
    }

    /**
     * Hands a copy of {@code partition} to {@code target}, chunk by chunk ({@link HandOff}).
     * Completes with true once the target acknowledged the last chunk, false at the first chunk it
     * does not acknowledge.
     *
     * @param copy          the copy, asked when the push gets its turn
     */
    CompletableFuture<Boolean> push(Member target, int partition, Supplier<Outgoing> copy) {
        CompletableFuture<Boolean> done = new CompletableFuture<>();
        enqueue(() -> {
            Outgoing outgoing;
            try {
                outgoing = copy.get();
            } catch (RuntimeException e) {
                done.completeExceptionally(e);
                return;
            }
            long epoch = outgoing.epoch();
            Transfers.Snapshot snapshot = outgoing.snapshot();
            if (!beginWait(target, done)) return;
            messenger
                    .request(target.address(), new Digest(partition), chunkTimeout)
                    .whenComplete((r, e) -> {
                        if (!resume(done)) return;
                        if (!(r instanceof Leaves leaves)) {
                            done.complete(false);
                            return;
                        }
                        scheduler.execute("partition-digest", () -> {
                            List<EntryVersion> differing = Transfers.differing(snapshot.versions(), leaves.hashes());
                            send(
                                    target,
                                    partition,
                                    epoch,
                                    snapshot,
                                    differing,
                                    ids.getAsLong(),
                                    0,
                                    0,
                                    done,
                                    chunkTimeout);
                        });
                    });
        });
        done.whenComplete((r, e) -> release());
        return done;
    }

    private void send(
            Member target,
            int partition,
            long epoch,
            Transfers.Snapshot snapshot,
            List<EntryVersion> versions,
            long transfer,
            int seq,
            int from,
            CompletableFuture<Boolean> done,
            Duration timeout) {
        int end = Transfers.cut(versions, from);
        boolean last = end >= versions.size();
        List<StoredEntry> entries;
        try {
            entries = Transfers.load(snapshot.loader(), versions.subList(from, end));
        } catch (RuntimeException e) {
            done.completeExceptionally(e);
            return;
        }
        HandOff chunk = new HandOff(
                partition,
                epoch,
                entries,
                from == 0 ? snapshot.eventMarks() : Map.of(),
                snapshot.items(from == 0, last),
                transfer,
                seq,
                last);
        if (!beginWait(target, done)) return;
        messenger.request(target.address(), chunk, timeout).whenComplete((response, error) -> {
            if (!resume(done)) return;
            if (!(response instanceof Ack)) {
                LOG.log(
                        System.Logger.Level.DEBUG,
                        () -> "A hand-off of partition " + partition + " to " + target + " stopped: "
                                + (error == null ? "refused" : "failed"));
                done.complete(false);
            } else if (last) {
                done.complete(true);
            } else {
                scheduler.execute(
                        "partition-handoff",
                        () -> send(
                                target, partition, epoch, snapshot, versions, transfer, seq + 1, end, done, timeout));
            }
        });
    }
}
