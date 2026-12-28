package io.fginc.legio.dataset.api;

import static io.fginc.legio.dataset.api.DatasetJob.OutcomeStatus.CANCELLED;
import static io.fginc.legio.dataset.api.DatasetJob.OutcomeStatus.COMMITTING;
import static io.fginc.legio.dataset.api.DatasetJob.OutcomeStatus.EXPIRED;
import static io.fginc.legio.dataset.api.DatasetJob.OutcomeStatus.FAILED;
import static io.fginc.legio.dataset.api.DatasetJob.OutcomeStatus.RUNNING;
import static io.fginc.legio.dataset.api.DatasetJob.OutcomeStatus.SUCCEEDED;

import io.fginc.legio.MemberContext;
import io.fginc.legio.api.LegioException;
import io.fginc.legio.dataset.api.DatasetJob.Access;
import io.fginc.legio.dataset.api.DatasetJob.Outcome;
import io.fginc.legio.dataset.api.DatasetJob.OutcomeStatus;
import java.time.Duration;
import java.time.Instant;
import java.util.AbstractMap.SimpleImmutableEntry;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeoutException;
import java.util.function.Supplier;

/**
 * One reserved entry per logical action, independent of the engine's attempts and partition chunks.
 * A conditional replace on the primary decides between publication and cancellation. A sink must
 * first reserve COMMITTING. No late attempt can recreate an absent or overwritten entry.
 */
final class DatasetPublications {
    static final String MAP = io.fginc.legio.dataset.api.Datasets.SERVICE.controlPrefix() + "publications";
    private static final long GRACE = Duration.ofMinutes(1).toMillis();
    private static final long PENDING_TTL = Duration.ofHours(24).toMillis();
    private static final int LIMIT = 256 * 1024;
    private static final Duration POLL = Duration.ofMillis(500);

    private final MemberContext node;
    private final io.fginc.legio.spi.Serializer format = MemberContext.systemFormat();

    DatasetPublications(MemberContext node) {
        this.node = node;
    }

    @FunctionalInterface
    interface Commit {
        void run() throws Exception;
    }

    private record Entry(
            String owner,
            Access access,
            OutcomeStatus status,
            long expires,
            String map,
            boolean effects,
            String error,
            byte[] result) {
        Entry move(OutcomeStatus next, long deadline, String failure, byte[] bytes) {
            return new Entry(owner, access, next, deadline, map, effects, failure, bytes);
        }

        void check(String member, boolean cancel) {
            if (!owner.equals(member)
                    && !access.controllers().contains(member)
                    && (cancel || !access.readers().contains(member))) {
                throw new SecurityException("Member cannot " + (cancel ? "cancel" : "read") + " this dataset action");
            }
        }
    }

    enum View {
        STATUS,
        VALUE,
        PREVIEW
    }

    Optional<Outcome> read(String id, View view) {
        byte[] raw = current(id);
        if (raw == null) return Optional.empty();
        Entry entry = (Entry) format.fromBytes(raw);
        entry.check(node.self().uuid(), false);
        Instant expires = entry.expires == 0 ? null : Instant.ofEpochMilli(entry.expires);
        if (expires != null && node.clock().millis() >= entry.expires) {
            return Optional.of(new Outcome(EXPIRED, null, expires, null, null, entry.effects));
        }
        // Decode application objects only after both checks.
        Object value = entry.result == null
                ? null
                : switch (view) {
                    case STATUS -> null;
                    case VALUE -> decode(entry.result);
                    case PREVIEW -> preview(entry.result);
                };
        return Optional.of(new Outcome(entry.status, value, expires, entry.error, entry.map, entry.effects));
    }

    private String preview(byte[] bytes) {
        // Use the built-in format without any registered application codecs. In particular,
        // never call a custom Serializer.describe(), which may delegate to fromBytes().
        if (node.builtInSerializer()) {
            try {
                String text = format.describe(bytes);
                return text.length() <= 4096 ? text : text.substring(0, 4096) + "…";
            } catch (LegioException unsupported) {
                // A custom type may require an application codec.
            }
        }
        return "<application result: use Datasets.outcome>";
    }

    boolean cancel(String id) {
        byte[] raw = current(id);
        if (raw == null) return false;
        Entry entry = (Entry) format.fromBytes(raw);
        entry.check(node.self().uuid(), true);
        if (entry.status != RUNNING)
            return entry.status == CANCELLED && node.clock().millis() < entry.expires;
        return replace(id, raw, terminal(entry, CANCELLED, null, null)) || cancelled(id);
    }

    private boolean cancelled(String id) {
        byte[] raw = current(id);
        return raw != null && ((Entry) format.fromBytes(raw)).status == CANCELLED;
    }

    <R> CompletableFuture<R> publish(
            String id,
            Access access,
            StagePipeline.Sink action,
            Supplier<CompletableFuture<R>> start,
            Commit commit,
            boolean localEffects) {
        String map = action instanceof StagePipeline.SaveToMap save ? save.map() : null;
        boolean effects = localEffects
                || map != null
                || action instanceof StagePipeline.Write
                || action instanceof StagePipeline.ForEach;
        Entry running = new Entry(node.self().uuid(), access, RUNNING, 0, map, effects, null, null);
        byte[] expected = format.toBytes(running);
        try {
            if (!node.maps(Datasets.SERVICE).compareAndSet(MAP, format.toBytes(id), null, expected, PENDING_TTL)) {
                return CompletableFuture.failedFuture(new LegioException("Existing dataset action " + id));
            }
        } catch (RuntimeException e) {
            return CompletableFuture.failedFuture(e);
        }
        CompletableFuture<R> done = new CompletableFuture<>() {
            @Override
            public boolean cancel(boolean interrupt) {
                if (isDone()) return isCancelled();
                return DatasetPublications.this.cancel(id) && super.cancel(interrupt);
            }
        };
        try {
            CompletableFuture<R> job = start.get();
            done.whenComplete((v, error) -> {
                if (error != null) job.cancel(true);
            });
            node.scheduler().execute("dataset-publish", () -> finish(id, running, expected, job, commit, done));
        } catch (RuntimeException e) {
            fail(id, running, expected, e, done);
        }
        return done;
    }

    private <R> void finish(
            String id,
            Entry running,
            byte[] expected,
            CompletableFuture<R> job,
            Commit commit,
            CompletableFuture<R> done) {
        try {
            R value = await(id, job);
            byte[] result = encode(value);
            if (commit != null) {
                Entry committing = running.move(COMMITTING, 0, null, null);
                if (!replace(id, expected, committing)) {
                    lost(id, done);
                    return;
                }
                expected = format.toBytes(committing);
                commit.run();
            }
            if (replace(id, expected, terminal(running, SUCCEEDED, null, result))) {
                done.complete(value);
            } else {
                lost(id, done);
            }
        } catch (Exception e) {
            fail(id, running, expected, e instanceof ExecutionException ? e.getCause() : e, done);
            if (e instanceof InterruptedException) Thread.currentThread().interrupt();
        }
    }

    /** Wait off the completion thread. A remote cancellation may arrive while a task is blocked. */
    private <R> R await(String id, CompletableFuture<R> job) throws InterruptedException, ExecutionException {
        while (true) {
            try {
                return node.scheduler().await(job, POLL);
            } catch (TimeoutException timeout) {
                byte[] raw;
                try {
                    raw = current(id);
                } catch (LegioException unavailable) {
                    // A missed poll during a primary change is not a decision. A final CAS
                    // still fences this action against a concurrent cancellation.
                    if (!node.isRunning()) throw unavailable;
                    continue;
                }
                if (raw == null) throw new LegioException("Dataset publication lost for " + id);
                if (((Entry) format.fromBytes(raw)).status == CANCELLED) throw new CancellationException(id);
            }
        }
    }

    private void fail(String id, Entry running, byte[] expected, Throwable error, CompletableFuture<?> done) {
        try {
            String message = error.toString();
            if (message.length() > 2048) message = message.substring(0, 2048);
            if (replace(id, expected, terminal(running, FAILED, message, null))) {
                done.completeExceptionally(error);
            } else {
                lost(id, done);
            }
        } catch (RuntimeException failure) {
            failure.addSuppressed(error);
            done.completeExceptionally(failure);
        }
    }

    private void lost(String id, CompletableFuture<?> done) {
        done.completeExceptionally(
                cancelled(id)
                        ? new CancellationException(id)
                        : new LegioException("Dataset publication lost for " + id));
    }

    private Entry terminal(Entry entry, OutcomeStatus status, String error, byte[] bytes) {
        long expires = node.clock().millis() + entry.access.retention().toMillis();
        return entry.move(status, expires, error, bytes);
    }

    private byte[] current(String id) {
        return node.maps(Datasets.SERVICE).primary(MAP, format.toBytes(id));
    }

    private boolean replace(String id, byte[] expected, Entry next) {
        byte[] bytes = format.toBytes(next);
        long ttl = next.expires == 0 ? PENDING_TTL : next.access.retention().toMillis() + GRACE;
        try {
            return node.maps(Datasets.SERVICE).compareAndSet(MAP, format.toBytes(id), expected, bytes, ttl);
        } catch (LegioException unknown) {
            // Recover an applied write whose answer was lost, without replaying a sink commit.
            if (Arrays.equals(current(id), bytes)) return true;
            throw unknown;
        }
    }

    // Entries travel as separate key/value bytes, even with Java serialization off.
    private record Pair(Object key, Object value) {
        static Object encode(Object value) {
            return value instanceof Map.Entry<?, ?> e ? new Pair(e.getKey(), e.getValue()) : value;
        }

        static Object decode(Object value) {
            return value instanceof Pair p ? new SimpleImmutableEntry<>(p.key, p.value) : value;
        }
    }

    private byte[] encode(Object value) {
        if (value == null) return null;
        if (value instanceof List<?> list) {
            if (list.size() > LIMIT) throw tooLarge();
            value = list.stream().map(Pair::encode).toList();
        } else if (value instanceof Optional<?> first) {
            value = first.map(Pair::encode);
        }
        byte[] bytes = node.serializer().toBytes(value);
        if (bytes.length > LIMIT) throw tooLarge();
        return bytes;
    }

    private static LegioException tooLarge() {
        return new LegioException("Dataset publication exceeds 256 KiB. Use saveToMapTracked for a named output.");
    }

    private Object decode(byte[] bytes) {
        Object value = node.serializer().fromBytes(bytes);
        if (value instanceof List<?> list) {
            return list.stream().map(Pair::decode).toList();
        }
        if (value instanceof Optional<?> first) {
            return first.map(Pair::decode);
        }
        return value;
    }
}
