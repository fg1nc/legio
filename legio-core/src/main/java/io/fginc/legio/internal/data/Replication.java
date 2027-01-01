package io.fginc.legio.internal.data;

import io.fginc.legio.Member;
import io.fginc.legio.ReplicaState;
import io.fginc.legio.internal.data.DataMessages.Backup;
import io.fginc.legio.internal.data.DataMessages.BackupAck;
import io.fginc.legio.internal.data.DataMessages.Backups;
import io.fginc.legio.internal.data.DataMessages.Copy;
import io.fginc.legio.internal.data.DataMessages.Probe;
import io.fginc.legio.internal.data.Hints.Hint;
import io.fginc.legio.internal.net.Failure;
import io.fginc.legio.internal.net.Messenger;
import io.fginc.legio.internal.partition.PartitionMessages.ReadRepair;
import io.fginc.legio.internal.partition.PartitionService;
import io.fginc.legio.internal.partition.PartitionService.BackupVerdict;
import io.fginc.legio.internal.time.Scheduler;
import io.fginc.legio.spi.Message;
import io.fginc.legio.spi.PartitionStore;
import io.fginc.legio.spi.Versioned;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeoutException;

/** Fan out in parallel. Never wait for the slowest replica after reaching the requested threshold. */
final class Replication {
    private final PartitionService partitions;
    private final PartitionStore store;
    private final MapEvents events;
    private final Messenger messenger;
    private final Scheduler scheduler;

    /** Hints kept at most; past it a missed write is left to the next anti-entropy round. */
    static final int MAX_HINTS = 65_536;

    /** Hints replayed per {@link #retry()} call. */
    static final int RETRY_BATCH = 4_096;

    private final Hints hints = new Hints(MAX_HINTS);

    Replication(
            PartitionService partitions,
            PartitionStore store,
            MapEvents events,
            Messenger messenger,
            Scheduler scheduler) {
        this.partitions = partitions;
        this.store = store;
        this.events = events;
        this.messenger = messenger;
        this.scheduler = scheduler;
    }

    /**
     * Copies that hold a write, primary included (the fewest, for several backups at once), and why
     * a backup refused it for good: empty when none did.
     */
    record Acknowledged(int copies, String refusal) {}

    private static final class Replies<T> {
        private final CompletableFuture<List<T>> ready = new CompletableFuture<>();
        private final List<T> accepted = new ArrayList<>();
        private final int needed;
        private int remaining;
        private String refusal = "";

        Replies(int backups, int needed) {
            this.needed = needed;
            remaining = backups;
            if (needed == 0 || backups < needed) ready.complete(List.of());
        }

        synchronized void receive(Message answer, T copy) {
            if (ready.isDone()) return;
            if (copy != null) accepted.add(copy);
            else if (answer instanceof Failure f && !Failure.NODE_STOPPED.equals(f.message())) refusal = f.message();
            remaining--;
            if (accepted.size() >= needed || remaining == 0) ready.complete(List.copyOf(accepted));
        }

        synchronized String refusal() {
            return refusal;
        }

        synchronized List<T> acceptedSoFar() {
            return List.copyOf(accepted);
        }
    }

    private <T> List<T> await(Replies<T> replies) {
        List<T> accepted = await(replies.ready, null);
        return accepted == null ? List.of() : accepted;
    }

    /** The value of {@code future}; {@code null} when it is not there after {@code patience} ({@code null}: no limit). */
    private <T> T await(CompletableFuture<T> future, Duration patience) {
        try {
            return patience == null ? scheduler.await(future) : scheduler.await(future, patience);
        } catch (TimeoutException e) {
            return null;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return null;
        } catch (ExecutionException impossible) {
            throw new IllegalStateException(impossible);
        }
    }

    Copy probe(Probe request) {
        int p = request.partition();
        return partitions.withLock(p, () -> {
            if (partitions.state(p) != ReplicaState.ACTIVE) return new Copy(BackupVerdict.NOT_REPLICA, null);
            if (!partitions.acceptsFrom(p, request.epoch())) return new Copy(BackupVerdict.STALE, null);
            return new Copy(BackupVerdict.ACCEPTED, store.get(p, request.map(), request.key()));
        });
    }

    record Observed(Member member, Versioned value) {}

    List<Observed> read(List<Member> replicas, Probe request, int required) {
        Replies<Observed> replies = new Replies<>(replicas.size() - 1, required - 1);
        for (Member m : replicas.subList(1, replicas.size())) {
            messenger.request(m.address(), request).whenComplete((answer, error) -> {
                if (answer instanceof Copy c && c.verdict() == BackupVerdict.STALE)
                    stale(request.partition(), request.epoch());
                replies.receive(
                        answer,
                        answer instanceof Copy c && c.verdict() == BackupVerdict.ACCEPTED
                                ? new Observed(m, c.value())
                                : null);
            });
        }
        return await(replies);
    }

    /** Only a resolver can choose an older winner. Do not send it as an unconditional write or hint. */
    void repair(List<Member> replicas, Backup backup, List<Observed> replies) {
        var newer = new HashMap<Member, Versioned>();
        for (Observed reply : replies) {
            if (reply.value() != null && reply.value().supersedes(backup.value())) {
                newer.put(reply.member(), reply.value());
            }
        }
        for (Member m : replicas.subList(1, replicas.size())) {
            Versioned observed = newer.get(m);
            if (observed != null) {
                messenger.send(
                        m.address(),
                        new ReadRepair(
                                backup.partition(),
                                backup.epoch(),
                                replicas.getFirst().uuid(),
                                backup.map(),
                                backup.key(),
                                observed.timestamp(),
                                observed.writer(),
                                observed.removed(),
                                backup.value()));
            } else {
                send(m, backup, null);
            }
        }
    }

    private void stale(int partition, long epoch) {
        scheduler.execute("stale-replica", () -> {
            if (partitions.epoch(partition) == epoch) partitions.resync(partition);
        });
    }

    Acknowledged write(List<Member> replicas, Backup backup, int required) {
        return write(replicas, backup, required, null);
    }

    /** {@link #write(List, List, int, Duration)} for one backup. */
    Acknowledged write(List<Member> replicas, Backup backup, int required, Duration patience) {
        Replies<Message> replies = new Replies<>(replicas.size() - 1, required - 1);
        for (Member m : replicas.subList(1, replicas.size())) send(m, backup, replies);
        if (patience != null && !replies.ready.isDone()) await(replies.ready, patience);
        return new Acknowledged(acknowledged(replies, patience) + 1, replies.refusal());
    }

    /**
     * Sends several backups at once, until each reached {@code required} copies. Waits at most
     * {@code patience} in all ({@code null}: until every backup answered or timed out), and then
     * counts only the copies acknowledged by then; a backup that answers later, or not at all, is
     * still handled as usual (a failure leaves a hint to replay).
     */
    Acknowledged write(List<Member> replicas, List<Backup> backups, int required, Duration patience) {
        List<Replies<Message>> all = new ArrayList<>(backups.size());
        for (Backup backup : backups) {
            Replies<Message> replies = new Replies<>(replicas.size() - 1, required - 1);
            all.add(replies);
            for (Member m : replicas.subList(1, replicas.size())) send(m, backup, replies);
        }
        if (patience != null && !all.stream().allMatch(r -> r.ready.isDone())) {
            await(CompletableFuture.allOf(all.stream().map(r -> r.ready).toArray(CompletableFuture[]::new)), patience);
        }
        int copies = Integer.MAX_VALUE;
        String refusal = "";
        for (Replies<Message> replies : all) {
            copies = Math.min(copies, acknowledged(replies, patience) + 1);
            if (refusal.isEmpty()) refusal = replies.refusal();
        }
        return new Acknowledged(copies, refusal);
    }

    /**
     * Sends several backups without waiting for them; the future completes once every copy answered
     * or failed. A failure leaves a hint to replay, as with {@link #write}.
     */
    CompletableFuture<Void> send(List<Member> replicas, List<Backup> backups) {
        List<CompletableFuture<List<Message>>> all = new ArrayList<>(backups.size());
        for (Backup backup : backups) {
            Replies<Message> replies = new Replies<>(replicas.size() - 1, replicas.size() - 1);
            all.add(replies.ready);
            for (Member m : replicas.subList(1, replicas.size())) send(m, backup, replies);
        }
        return CompletableFuture.allOf(all.toArray(CompletableFuture[]::new));
    }

    /**
     * Sends a backup without waiting for it; the future tells, once every copy answered or failed, whether all of
     * them accepted it. A failure leaves a hint to replay, as with {@link #write}.
     */
    CompletableFuture<Boolean> confirm(List<Member> replicas, Backup backup) {
        int backups = replicas.size() - 1;
        Replies<Message> replies = new Replies<>(backups, backups);
        for (Member m : replicas.subList(1, replicas.size())) send(m, backup, replies);
        return replies.ready.thenApply(accepted -> accepted.size() == backups);
    }

    /** The copies of a group of writes, on their way to the backups. */
    static final class Sending {
        private final Replies<Message> replies;

        private Sending(Replies<Message> replies) {
            this.replies = replies;
        }

        /** Completes once enough backups hold the group, or every backup answered or failed. */
        CompletableFuture<?> ready() {
            return replies.ready;
        }

        /** The copies that hold the whole group so far. */
        Acknowledged acknowledged() {
            return new Acknowledged(replies.acceptedSoFar().size() + 1, replies.refusal());
        }
    }

    /**
     * Sends a group of writes without waiting for it. A backup that fails to keep one of them, or does
     * not answer, leaves a hint to replay for each, as with {@link #write}.
     *
     * @param wanted copies to wait for, primary included
     */
    Sending send(List<Member> replicas, Backups group, int wanted) {
        Replies<Message> replies = new Replies<>(replicas.size() - 1, wanted - 1);
        Message message = group;
        if (group.writes().size() == 1) {
            Backups.Write w = group.writes().getFirst();
            message = new Backup(
                    group.map(), group.partition(), group.epoch(), w.key(), w.value(), w.event(), w.receipt());
        }
        List<byte[]> keys = group.writes().stream().map(Backups.Write::key).toList();
        for (Member m : replicas.subList(1, replicas.size())) {
            send(m, message, group.map(), group.partition(), group.epoch(), keys, replies);
        }
        return new Sending(replies);
    }

    /** Waits until every future completed, at most {@code patience} in all ({@code null}: no limit). */
    void await(Collection<? extends CompletableFuture<?>> sent, Duration patience) {
        if (!sent.isEmpty()) await(CompletableFuture.allOf(sent.toArray(CompletableFuture[]::new)), patience);
    }

    /** The backups that acknowledged: all of them, or after {@code patience} those that did by then. */
    private int acknowledged(Replies<Message> replies, Duration patience) {
        return (patience == null || replies.ready.isDone() ? await(replies) : replies.acceptedSoFar()).size();
    }

    private void send(Member m, Backup backup, Replies<Message> replies) {
        send(m, backup, backup.map(), backup.partition(), backup.epoch(), List.of(backup.key()), replies);
    }

    private void send(
            Member m,
            Message copies,
            String map,
            int partition,
            long epoch,
            List<byte[]> keys,
            Replies<Message> replies) {
        messenger.request(m.address(), copies).whenComplete((answer, error) -> {
            boolean ok = answer instanceof BackupAck ack && ack.verdict() == BackupVerdict.ACCEPTED;
            if (!ok) {
                if (answer instanceof BackupAck ack && ack.verdict() == BackupVerdict.STALE) stale(partition, epoch);
                for (byte[] key : keys) hints.add(new Hint(m.uuid(), partition, map, ByteBuffer.wrap(key)));
            }
            if (replies != null) replies.receive(answer, ok ? answer : null);
        });
    }

    /** Drain a finite batch. Failed retries go to the back of the queue. */
    void retry() {
        List<Hint> batch = hints.take(RETRY_BATCH);
        for (Hint hint : batch) {
            int p = hint.partition();
            Member target = partitions.table().replicas(p).stream()
                    .filter(m -> m.uuid().equals(hint.member()))
                    .findFirst()
                    .orElse(null);
            if (target == null || !partitions.isPrimary(p)) continue;
            Backup backup = partitions.withLock(p, () -> {
                if (!partitions.serves(p)) {
                    hints.add(hint);
                    return null;
                }
                byte[] key = hint.key().array();
                Versioned value = store.get(p, hint.map(), key);
                // the write the backup missed carried the places of its event too
                return value == null
                        ? null
                        : new Backup(
                                hint.map(), p, partitions.epoch(p), key, value, events.latest(p, hint.map()), null);
            });
            if (backup != null) send(target, backup, null);
        }
    }
}
