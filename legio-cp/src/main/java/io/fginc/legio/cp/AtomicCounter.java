package io.fginc.legio.cp;

import io.fginc.legio.CpAtomicLong;
import io.fginc.legio.cp.OptimisticChange.Change;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.function.LongFunction;
import java.util.function.LongUnaryOperator;

final class AtomicCounter extends CpAtomicLong {
    private final CpStructures structures;

    /** The value as {@link OptimisticChange} sees it. */
    private final OptimisticChange.Cell<Long> cell = new OptimisticChange.Cell<>() {
        @Override
        public Long read() {
            return get();
        }

        @Override
        public boolean compareAndSet(Long expected, Long update) {
            return AtomicCounter.this.compareAndSet(expected, update);
        }
    };

    AtomicCounter(String name, CpStructures structures) {
        super(CpStructuresProtocol.checkedName(name));
        this.structures = structures;
    }

    @Override
    public long get() {
        return structures.get(name());
    }

    @Override
    public void set(long value) {
        structures.set(name(), value);
    }

    @Override
    public long getAndSet(long value) {
        return structures.getAndSet(name(), value);
    }

    @Override
    public long addAndGet(long delta) {
        return structures.addAndGet(name(), delta);
    }

    @Override
    public long getAndAdd(long delta) {
        return structures.addAndGet(name(), delta) - delta;
    }

    @Override
    public long incrementAndGet() {
        return addAndGet(1);
    }

    @Override
    public boolean compareAndSet(long expected, long update) {
        return structures.compareAndSet(name(), expected, update);
    }

    @Override
    public long alterAndGet(LongUnaryOperator function) {
        return change(function).after();
    }

    @Override
    public long getAndAlter(LongUnaryOperator function) {
        return change(function).before();
    }

    private Change<Long> change(LongUnaryOperator function) {
        Objects.requireNonNull(function, "function");
        return structures.changes().run("atomic long", name(), cell, function::applyAsLong);
    }

    @Override
    public CompletableFuture<Long> getAsync() {
        return structures.getAsync(name());
    }

    @Override
    public CompletableFuture<Void> setAsync(long value) {
        return structures.setAsync(name(), value);
    }

    @Override
    public CompletableFuture<Long> getAndSetAsync(long value) {
        return structures.getAndSetAsync(name(), value);
    }

    @Override
    public CompletableFuture<Long> addAndGetAsync(long delta) {
        return structures.addAndGetAsync(name(), delta, 0);
    }

    @Override
    public CompletableFuture<Long> getAndAddAsync(long delta) {
        return structures.addAndGetAsync(name(), delta, delta);
    }

    @Override
    public CompletableFuture<Boolean> compareAndSetAsync(long expected, long update) {
        return structures.compareAndSetAsync(name(), expected, update);
    }

    @Override
    public CompletableFuture<Void> alterAsync(LongUnaryOperator function) {
        Objects.requireNonNull(function, "function");
        return structures.runAsync(() -> {
            alter(function);
            return null;
        });
    }

    @Override
    public CompletableFuture<Long> alterAndGetAsync(LongUnaryOperator function) {
        Objects.requireNonNull(function, "function");
        return structures.runAsync(() -> alterAndGet(function));
    }

    @Override
    public CompletableFuture<Long> getAndAlterAsync(LongUnaryOperator function) {
        Objects.requireNonNull(function, "function");
        return structures.runAsync(() -> getAndAlter(function));
    }

    @Override
    public <R> CompletableFuture<R> applyAsync(LongFunction<R> function) {
        Objects.requireNonNull(function, "function");
        return structures.runAsync(() -> apply(function));
    }
}
