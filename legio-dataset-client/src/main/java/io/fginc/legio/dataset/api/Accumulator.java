package io.fginc.legio.dataset.api;

import io.fginc.legio.Mandatum;
import java.io.Serializable;
import java.util.Objects;

/**
 * A value that the functions of dataset jobs add to on the members, and that the member that made
 * it reads once the jobs end: counters of skipped lines, sums, the largest element seen. Made by
 * {@link Datasets#accumulator} or {@link Datasets#counter}.
 *
 * <pre>{@code
 * Accumulator<Long> malformed = datasets.counter();
 * long valid = datasets.fromMap("lines").values()
 *         .filter(line -> {
 *             boolean ok = line.contains(";");
 *             if (!ok) malformed.add(1L);
 *             return ok;
 *         })
 *         .count();
 * long skipped = malformed.value();   // read here, after the action
 * }</pre>
 *
 * <p><b>How it counts.</b> Each task adds to its own copy, starting from the zero value. The copy
 * of each partition travels back with the job's result and the member that made the accumulator
 * merges it in when the action returns. A partition computed again (after a lost member, a retried
 * task) is counted once: only the run whose output the job keeps counts, so the value of a job that
 * succeeded counts each partition of each stage exactly once. A job that fails adds nothing. A
 * dataset used by two actions is computed, and counted, twice.
 *
 * <p><b>Pitfalls.</b> {@code merge} must be associative and commutative, and the values immutable:
 * the order in which the copies are merged is not fixed. The values travel with Java serialization
 * and stay in the job's state until it ends: keep them small. Only the jobs submitted from the
 * member that made the accumulator update it. Inside a function, {@link #value()}
 * gives only what this task added so far. An accumulator captured by an ordinary compute task
 * ({@link Mandatum}) is not resolved: {@link #add} fails there.
 *
 * @param <T> type of the value
 */
public final class Accumulator<T> implements Serializable {

    private static final long serialVersionUID = 1L;

    private final String id;
    private final T zero;
    private final Dataset.BinaryOperator<T> merge;
    /** Guards {@link #value} and {@link #touched}; {@code null} on a copy that is not resolved. */
    private final transient Object lock;

    private transient T value;
    private transient boolean touched;

    Accumulator(String id, T zero, Dataset.BinaryOperator<T> merge) {
        this.id = Objects.requireNonNull(id, "id");
        this.zero = Objects.requireNonNull(zero, "zero");
        this.merge = Objects.requireNonNull(merge, "merge");
        this.lock = new Object();
        this.value = zero;
    }

    /// Merges `update` into the value: into this task's copy inside a function, into the value itself on
    /// the member that made the accumulator.
    ///
    /// @param update contribution to combine with the accumulated state
    /// @throws IllegalStateException in an ordinary compute task
    public void add(T update) {
        Objects.requireNonNull(update, "update");
        synchronized (lock()) {
            value = merge.apply(value, update);
            touched = true;
        }
    }

    /// On the member that made it, the zero value merged with every job that ended since, and what was
    /// added here; inside a function, what this task added so far.
    ///
    /// @return the contributions merged so far on the creating member
    public T value() {
        synchronized (lock()) {
            return value;
        }
    }

    /** Sets the value back to zero. */
    public void reset() {
        synchronized (lock()) {
            value = zero;
            touched = false;
        }
    }

    /// {@return the id that ties the copies of the tasks to this accumulator}
    public String id() {
        return id;
    }

    /** A fresh copy, at zero, for one task. */
    Accumulator<T> forTask() {
        return new Accumulator<>(id, zero, merge);
    }

    /** Whether {@link #add} was called on this copy. */
    boolean touched() {
        synchronized (lock()) {
            return touched;
        }
    }

    /** Merges a task's copy, as {@link #forTask} made it then {@link #value()} gave it. */
    @SuppressWarnings("unchecked")
    void absorb(Object partial) {
        add((T) partial);
    }

    private Object lock() {
        if (lock == null) {
            throw new IllegalStateException(
                    "Accumulator " + id + " is used in the functions of a dataset, or on the member that made it");
        }
        return lock;
    }

    @Override
    public String toString() {
        return lock == null ? "Accumulator " + id : "Accumulator " + id + " = " + value();
    }
}
