package io.fginc.legio.dataset.api;

import io.fginc.legio.LegioMap;
import io.fginc.legio.MemberContext;
import io.fginc.legio.api.LegioException;
import java.io.IOException;
import java.io.Serializable;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;

/**
 * The values of {@link Broadcast}s: written once in the reserved map {@value #MAP}, as Java
 * serialization bytes, and kept in this member's memory once read, for the next tasks. The memory
 * keeps the {@value #KEPT} values used last. Tasks that need a value at the same time read it once:
 * the others wait for it through the node's {@link Scheduler}.
 */
final class BroadcastStore {

    /** The reserved map of broadcast values, by broadcast id. */
    static final String MAP = io.fginc.legio.dataset.api.Datasets.SERVICE.controlPrefix() + "broadcasts";

    static final int KEPT = 64;

    private final LegioMap<String, byte[]> values;
    private final io.fginc.legio.spi.ServiceScheduler scheduler;
    private final MemberContext filter;
    /** Each value, read or being read, in the order of last use. Guarded by itself. */
    private final Map<String, CompletableFuture<Object>> kept = new LinkedHashMap<>(16, 0.75f, true);

    BroadcastStore(MemberContext node) {
        this.values = node.maps(Datasets.SERVICE).systemMap(MAP);
        this.scheduler = node.scheduler();
        this.filter = node;
    }

    /** Writes {@code value} under {@code id} and keeps it here. */
    <T> Broadcast<T> put(String id, T value) {
        if (!(value instanceof Serializable serializable)) {
            throw new IllegalArgumentException("A broadcast value must be Serializable: "
                    + (value == null ? "null" : value.getClass().getName()));
        }
        values.put(id, MemberContext.encodeTask(serializable));
        keep(id, CompletableFuture.completedFuture(value));
        return new Broadcast<>(id, value, this);
    }

    /**
     * The value of broadcast {@code id}: from this member's memory, or read once from the cluster.
     *
     * @throws LegioException when the broadcast was destroyed, or cannot be read
     */
    Object value(String id) {
        CompletableFuture<Object> mine = new CompletableFuture<>();
        CompletableFuture<Object> shared = keep(id, mine);
        if (shared == mine) {
            read(id, mine);
        }
        try {
            return scheduler.await(shared);
        } catch (ExecutionException e) {
            Throwable cause = e.getCause();
            throw cause instanceof LegioException legio
                    ? new LegioException(legio.getMessage(), legio)
                    : new LegioException("Cannot read broadcast " + id + ": " + cause, cause);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new LegioException("Interrupted while reading broadcast " + id, e);
        }
    }

    /** Reads broadcast {@code id} from the cluster into {@code future}; forgets it when that fails. */
    private void read(String id, CompletableFuture<Object> future) {
        try {
            byte[] bytes = values.get(id);
            if (bytes == null) {
                throw new LegioException("Broadcast " + id + " was destroyed");
            }
            future.complete(filter.decodeTask(bytes));
        } catch (IOException | ClassNotFoundException | RuntimeException e) {
            synchronized (kept) {
                kept.remove(id, future);
            }
            future.completeExceptionally(e);
        }
    }

    /** Keeps {@code future} unless one is kept for {@code id}; returns the one kept. */
    private CompletableFuture<Object> keep(String id, CompletableFuture<Object> future) {
        synchronized (kept) {
            CompletableFuture<Object> existing = kept.get(id);
            if (existing != null) {
                return existing;
            }
            kept.put(id, future);
            if (kept.size() > KEPT) {
                kept.remove(kept.keySet().iterator().next());
            }
            return future;
        }
    }

    /** Removes broadcast {@code id} from the cluster and from this member. */
    void remove(String id) {
        synchronized (kept) {
            kept.remove(id);
        }
        values.remove(id);
    }
}
