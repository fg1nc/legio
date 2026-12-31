package io.fginc.legio.cp;

import io.fginc.legio.CpMap;
import io.fginc.legio.MemberContext;
import io.fginc.legio.api.Coordination;
import io.fginc.legio.api.TextEntries;
import io.fginc.legio.spi.ServiceScheduler;
import java.time.Duration;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;

/** One Raft client per logical owner. HTTP request threads never determine lock identity. */
final class MemberSession implements Coordination {
    private static final long OWNER = 1;
    private final ConsensusProvider cp;
    private final MemberContext node;
    private final CpStructures structures;
    private final long lease;
    private final Set<MemberSession> sessions;
    private final ServiceScheduler.Cancellable timer;
    private long touched;
    private boolean closed;

    MemberSession(
            ConsensusProvider cp,
            MemberContext node,
            CpStructures structures,
            long lease,
            Set<MemberSession> sessions) {
        this.cp = cp;
        this.node = node;
        this.structures = structures;
        this.lease = lease;
        this.sessions = sessions;
        structures.failOnSessionLoss();
        touched = node.clock().millis();
        timer = node.scheduler().repeat(Duration.ofMillis(Math.min(1000, lease / 4)), this::expire);
    }

    private boolean expired(long now) {
        return structures.isClosed() || now - touched >= lease;
    }

    private void expire() {
        synchronized (this) {
            if (closed || !expired(node.clock().millis())) return;
            closed = true;
        }
        dispose();
    }

    public void renew() {
        synchronized (this) {
            long now = node.clock().millis();
            if (closed) throw new Lost();
            if (!expired(now)) {
                touched = now;
                return;
            }
            closed = true;
        }
        dispose();
        throw new Lost();
    }

    public void close() {
        synchronized (this) {
            if (closed) return;
            closed = true;
        }
        dispose();
    }

    private void dispose() {
        timer.cancel();
        sessions.remove(this);
        structures.close();
    }

    private String resource(String name) {
        renew();
        return CpStructuresProtocol.checkedName(TextEntries.mapName(name));
    }

    private Duration waitLimit(Duration timeout) {
        if (timeout.isNegative() || timeout.compareTo(Duration.ofMillis(lease)) >= 0)
            throw new IllegalArgumentException("Wait must be shorter than the CP lease");
        return timeout;
    }

    public long tryLock(String name, Duration timeout) {
        long fence = structures.lock(resource(name), OWNER, waitLimit(timeout));
        renew();
        return fence;
    }

    public void unlock(String name) {
        structures.unlock(resource(name), OWNER);
    }

    public boolean isLocked(String name) {
        return structures.isLocked(resource(name));
    }

    private SessionSemaphore semaphore(String name) {
        return new SessionSemaphore(resource(name), structures);
    }

    public boolean initSemaphore(String name, int permits) {
        return semaphore(name).init(permits);
    }

    public boolean tryAcquire(String name, int permits, Duration timeout) {
        boolean granted = semaphore(name).tryAcquire(permits, waitLimit(timeout));
        renew();
        return granted;
    }

    public void release(String name, int permits) {
        semaphore(name).release(permits);
    }

    public int availablePermits(String name) {
        return semaphore(name).availablePermits();
    }

    public int drainPermits(String name) {
        int taken = semaphore(name).drainPermits();
        renew();
        return taken;
    }

    public void increasePermits(String name, int permits) {
        semaphore(name).increasePermits(permits);
    }

    public void reducePermits(String name, int permits) {
        semaphore(name).reducePermits(permits);
    }

    private AtomicCounter counter(String name) {
        return new AtomicCounter(resource(name), structures);
    }

    public long get(String name) {
        return counter(name).get();
    }

    public void set(String name, long value) {
        counter(name).set(value);
    }

    public long addAndGet(String name, long delta) {
        return counter(name).addAndGet(delta);
    }

    public long getAndAdd(String name, long delta) {
        return counter(name).getAndAdd(delta);
    }

    public boolean compareAndSet(String name, long expected, long update) {
        return counter(name).compareAndSet(expected, update);
    }

    private CpMap<String, String> map(String name) {
        return cp.map(resource(name));
    }

    public String mapGet(String name, String key) {
        return map(name).get(TextEntries.key(key));
    }

    public int mapSize(String name) {
        return map(name).size();
    }

    public List<String> mapKeys(String name) {
        return map(name).keySet().stream().sorted().toList();
    }

    public boolean mapCompareAndSet(String name, String key, String expected, String update) {
        if (expected != null) TextEntries.value(expected);
        if (update != null) TextEntries.value(update);
        return map(name).compareAndSet(TextEntries.key(key), expected, update);
    }

    public String mapPut(String name, String key, String value) {
        return replace(name, key, TextEntries.value(value));
    }

    public String mapRemove(String name, String key) {
        return replace(name, key, null);
    }

    public String mapPutIfAbsent(String name, String key, String value) {
        return map(name).putIfAbsent(TextEntries.key(key), TextEntries.value(value));
    }

    public void mapSet(String name, String key, String value) {
        map(name).set(TextEntries.key(key), TextEntries.value(value));
    }

    public void mapDelete(String name, String key) {
        map(name).delete(TextEntries.key(key));
    }

    private String replace(String name, String raw, String value) {
        String key = TextEntries.key(raw);
        // Decode inside the transaction so an incompatible stored value cannot be overwritten.
        return map(name).transactAndGet(tx -> {
            String previous = tx.get(key);
            if (value == null) tx.remove(key);
            else tx.put(key, value);
            return previous;
        });
    }

    public boolean transact(List<Update> updates) {
        var batch = List.copyOf(updates);
        TextEntries.batchSize(batch.size());
        if (batch.isEmpty()) throw new IllegalArgumentException("Empty transaction");
        var keys = new HashSet<List<String>>();
        for (var change : batch) {
            if (!keys.add(List.of(TextEntries.mapName(change.map()), TextEntries.key(change.key()))))
                throw new IllegalArgumentException("Duplicate CP key");
            if (change.expected() != null) TextEntries.value(change.expected());
            if (change.value() != null) TextEntries.value(change.value());
        }
        var maps = batch.stream().map(u -> map(u.map())).toList();
        return maps.getFirst().transactAndGet(tx -> {
            for (int i = 0; i < batch.size(); i++) {
                var change = batch.get(i);
                if (!Objects.equals(tx.on(maps.get(i)).get(change.key()), change.expected())) return false;
            }
            for (int i = 0; i < batch.size(); i++) {
                var change = batch.get(i);
                var view = tx.on(maps.get(i));
                if (change.value() == null) view.remove(change.key());
                else view.put(change.key(), change.value());
            }
            return true;
        });
    }
}
