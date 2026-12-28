package io.fginc.legio.dataset.api;

import io.fginc.legio.Mandatum;
import java.io.Serializable;
import java.util.Objects;

/**
 * A read-only value shared by the tasks of dataset jobs, sent to each member once rather than with
 * every task. Made by {@link Datasets#broadcast}; read with {@link #value()} inside the functions of
 * a dataset.
 *
 * <pre>{@code
 * try (Broadcast<Map<String, String>> countries = datasets.broadcast(Map.of("alice", "FR", "bob", "DE"))) {
 *     Map<String, Long> perCountry = orders.toKeyed(o -> countries.value().get(o.customer()), o -> 1L)
 *             .reduceByKey(Long::sum)
 *             .collectAsMap();
 * }
 * }</pre>
 *
 * <p>A function that captures a plain variable carries a copy of it in every task. A function that
 * captures a broadcast carries only its id: the value is written once, with Java serialization, in a
 * map of the cluster (with its backups, so it outlives the member that made it), and each member
 * reads it the first time one of its tasks needs it, then keeps it in memory for the next tasks.
 * Use it for lookup tables, models or settings of a few megabytes at most that many tasks read.
 *
 * <p><b>Pitfalls.</b> The tasks of a member share one copy: never change it. The value stays in the
 * cluster until {@link #destroy()} (or {@link #close()}); a member may keep using its copy for a while
 * after that, so a broadcast is never updated in place: broadcast a new value instead. A broadcast
 * captured by an ordinary compute task ({@link Mandatum}) is not resolved: {@link #value()} works in
 * the functions of a dataset and on the member that made it.
 *
 * @param <T> type of the value
 */
public final class Broadcast<T> implements Serializable, AutoCloseable {

    private static final long serialVersionUID = 1L;

    private final String id;
    private final transient T value;
    private final transient boolean bound;
    private final transient BroadcastStore store;

    Broadcast(String id, T value, BroadcastStore store) {
        this.id = id;
        this.value = value;
        this.bound = true;
        this.store = store;
    }

    /// {@return the value}
    ///
    /// @throws IllegalStateException when read outside a dataset's function or the member that made it
    public T value() {
        if (!bound) {
            throw new IllegalStateException(
                    "Broadcast " + id + " is read in the functions of a dataset, or on the member that made it");
        }
        return value;
    }

    /// {@return the id under which the value is kept in the cluster}
    public String id() {
        return id;
    }

    /**
     * Removes the value from the cluster and from this member's memory. Jobs that read it afterwards
     * fail on members that do not hold it yet. Does nothing on a copy received by a task.
     */
    public void destroy() {
        if (store != null) {
            store.remove(id);
        }
    }

    /** {@link #destroy()}. */
    @Override
    public void close() {
        destroy();
    }

    /** This broadcast with the value a member read for it, for a task. */
    Broadcast<T> boundTo(T value) {
        return new Broadcast<>(id, value, null);
    }

    @Override
    public boolean equals(Object o) {
        return o instanceof Broadcast<?> other && other.id.equals(id);
    }

    @Override
    public int hashCode() {
        return Objects.hash(id);
    }

    @Override
    public String toString() {
        return "Broadcast " + id;
    }
}
