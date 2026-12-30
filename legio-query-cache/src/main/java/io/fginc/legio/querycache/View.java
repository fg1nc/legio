package io.fginc.legio.querycache;

import io.fginc.legio.api.LegioException;
import io.fginc.legio.api.MapFollower;
import io.fginc.legio.api.MapRegistration;
import io.fginc.legio.querycache.QueryCache.State;
import io.fginc.legio.querycache.QueryCache.Status;
import java.time.Duration;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;

/** The content of a {@link QueryCache}, fed by its registration. */
final class View<K, V> implements MapFollower<K, V> {

    private static final System.Logger LOG = System.getLogger(View.class.getName());

    /** The keys held of one partition. */
    private static final class Part<K> {
        /** Given since the partition was last in doubt. */
        Set<K> sure = new HashSet<>();
        /** Given before; what is still here when the partition is loaded no longer matches. */
        Set<K> doubtful = new HashSet<>();

        void doubt() {
            Set<K> before = doubtful;
            doubtful = sure;
            doubtful.addAll(before);
            sure = new HashSet<>();
        }
    }

    final String name;
    private final int maxEntries;

    /** Read without the lock, changed under it. */
    private final Map<K, V> entries = new ConcurrentHashMap<>();

    private volatile State state = State.LOADING;
    private volatile LegioException cause;

    private final ReentrantLock lock = new ReentrantLock();
    private final Condition changed = lock.newCondition();
    // guarded by the lock
    private final Map<Integer, Part<K>> parts = new HashMap<>();
    private MapRegistration registration;
    private long unreadable;
    private long staleSince;

    View(String name, int maxEntries) {
        this.name = name;
        this.maxEntries = maxEntries;
    }

    /** The registration to close with the view; at once if the view ended before it was known. */
    void opened(MapRegistration opened) {
        lock.lock();
        try {
            if (state != State.CLOSED) {
                registration = opened;
                return;
            }
        } finally {
            lock.unlock();
        }
        opened.close();
    }

    // --- the follower's calls -----------------------------------------------------------------------

    private Part<K> part(int partition) {
        return parts.computeIfAbsent(partition, p -> new Part<>());
    }

    @Override
    public void onEntry(int partition, K key, V value) {
        lock.lock();
        try {
            if (state == State.CLOSED) return;
            if (entries.size() < maxEntries || entries.containsKey(key) || forgetDoubtful()) {
                Part<K> part = part(partition);
                part.doubtful.remove(key);
                part.sure.add(key);
                entries.put(key, value);
                return;
            }
        } finally {
            lock.unlock();
        }
        close(new LegioException("View " + name + " needs more than its " + maxEntries
                + " entries: it is closed. Allow more, or narrow the predicate"));
    }

    /** Makes room at the expense of an entry in doubt, if any. */
    private boolean forgetDoubtful() {
        for (Part<K> part : parts.values()) {
            Iterator<K> doubtful = part.doubtful.iterator();
            if (doubtful.hasNext()) {
                entries.remove(doubtful.next());
                doubtful.remove();
                return true;
            }
        }
        return false;
    }

    @Override
    public void onRemoved(int partition, K key) {
        lock.lock();
        try {
            if (state == State.CLOSED) return;
            Part<K> part = part(partition);
            part.doubtful.remove(key);
            part.sure.remove(key);
            entries.remove(key);
        } finally {
            lock.unlock();
        }
    }

    @Override
    public void onStale(int partition) {
        lock.lock();
        try {
            if (partition < 0) {
                parts.values().forEach(Part::doubt);
            } else {
                part(partition).doubt();
            }
            if (state == State.READY) {
                staleSince = System.nanoTime();
                state = State.STALE;
            }
        } finally {
            lock.unlock();
        }
    }

    @Override
    public void onLoaded(int partition, int remaining) {
        lock.lock();
        try {
            if (state == State.CLOSED) return;
            Part<K> part = part(partition);
            part.doubtful.forEach(entries::remove);
            part.doubtful = new HashSet<>();
            if (remaining == 0) {
                state = State.READY;
                changed.signalAll();
            }
        } finally {
            lock.unlock();
        }
    }

    @Override
    public void onUnreadable(int partition) {
        lock.lock();
        try {
            unreadable++;
        } finally {
            lock.unlock();
        }
    }

    @Override
    public void onEnd(LegioException reason) {
        close(reason);
    }

    // --- the readers --------------------------------------------------------------------------------

    State state() {
        return state;
    }

    Status status() {
        lock.lock();
        try {
            Duration stale = state == State.STALE ? Duration.ofNanos(System.nanoTime() - staleSince) : Duration.ZERO;
            return new Status(state, entries.size(), maxEntries, unreadable, stale, cause);
        } finally {
            lock.unlock();
        }
    }

    boolean awaitReady(Duration timeout) throws InterruptedException {
        long left = timeout.compareTo(Duration.ofDays(365)) > 0 ? TimeUnit.DAYS.toNanos(365) : timeout.toNanos();
        lock.lockInterruptibly();
        try {
            while (state != State.READY) {
                if (state == State.CLOSED) throw unusable(State.CLOSED);
                if (left <= 0) return false;
                left = changed.awaitNanos(left);
            }
            return true;
        } finally {
            lock.unlock();
        }
    }

    private IllegalStateException unusable(State current) {
        return new IllegalStateException(
                "View " + name + (current == State.CLOSED ? " is closed" : " is still loading"), cause);
    }

    /** Called after the read: a view that closes changes its state before it drops its entries. */
    private void checkUsable() {
        State current = state;
        if (current == State.LOADING || current == State.CLOSED) throw unusable(current);
    }

    V get(K key) {
        V value = entries.get(Objects.requireNonNull(key, "key"));
        checkUsable();
        return value;
    }

    int size() {
        int size = entries.size();
        checkUsable();
        return size;
    }

    Map<K, V> entries() {
        lock.lock();
        try {
            checkUsable();
            return Collections.unmodifiableMap(new HashMap<>(entries));
        } finally {
            lock.unlock();
        }
    }

    // --- the end ------------------------------------------------------------------------------------

    /** Ends the view once; {@code reason} is {@code null} when its owner closes it. */
    void close(LegioException reason) {
        MapRegistration open;
        lock.lock();
        try {
            if (state == State.CLOSED) return;
            cause = reason;
            state = State.CLOSED;
            entries.clear();
            parts.clear();
            open = registration;
            registration = null;
            changed.signalAll();
        } finally {
            lock.unlock();
        }
        if (reason != null) LOG.log(System.Logger.Level.WARNING, "View " + name + " ended", reason);
        if (open != null) open.close();
    }

    /** The handle is gone; nothing to do when it was closed. */
    void forget() {
        if (state == State.CLOSED) return;
        LOG.log(System.Logger.Level.WARNING, "View " + name + " was dropped without being closed: closing it");
        close(null);
    }
}
