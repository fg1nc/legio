package io.fginc.legio.querycache;

import io.fginc.legio.api.LegioException;
import io.fginc.legio.api.LegioMap;
import io.fginc.legio.api.MapFollower;
import io.fginc.legio.api.MapPredicate;
import io.fginc.legio.api.MapRegistration;
import java.lang.ref.Cleaner;
import java.time.Duration;
import java.util.Map;
import java.util.Objects;

/**
 * A local, read-only view of the entries of a map that match a predicate. The cluster keeps it up to date:
 * a read costs a lookup in this JVM, never a request.
 *
 * <pre>{@code
 * try (QueryCache<String, String> late = QueryCache.open("late", orders, new MapPredicate("this = 'late'"))) {
 *     if (!late.awaitReady(Duration.ofSeconds(10))) return;
 *     String order = late.get("order-7"); // null: not late
 * }
 * }</pre>
 *
 * <p><b>State.</b> A view starts {@link State#LOADING}: a read throws, because an answer would be partial.
 * Once every matching entry is here it is {@link State#READY}. When it may miss changes it is
 * {@link State#STALE}: it answers with what it last knew, loads again by itself, then is ready again. Check
 * {@link #state()} when an old answer matters.
 *
 * <p><b>Consistency.</b> A change shows here a moment after it is made, the changes of one key in their
 * order. Changes of different keys are not ordered, and a write is not visible to its own author at once. A
 * cut is not noticed at once either: a view cut off stays {@code READY} for as long as its member takes to
 * notice, or 10 seconds on a client.
 *
 * <p><b>Memory.</b> At most {@code maxEntries} entries. One more ends the view: it frees its entries and is
 * {@link State#CLOSED}, with the reason in {@link #status()}. It never answers with part of the entries.
 *
 * <p>Close every view: an open one holds its entries here, and a queue on each member. The name only appears
 * in messages and logs; two views may share it, and each loads its own entries. Keys need {@code equals} and
 * {@code hashCode}. The values are shared by all readers: do not change them. Thread-safe.
 *
 * @param <K> the type of the keys
 * @param <V> the type of the values
 */
public final class QueryCache<K, V> implements AutoCloseable {

    /** Most entries of a view that names no limit. */
    public static final int DEFAULT_MAX_ENTRIES = 10_000;

    /** How far a view can be trusted. */
    public enum State {
        /** The entries are not all here yet: reads throw {@link IllegalStateException}. */
        LOADING,
        /** Every matching entry is here. */
        READY,
        /** Some changes may be missing: reads answer with the last known entries. It loads again by itself. */
        STALE,
        /** Over: reads throw {@link IllegalStateException}. */
        CLOSED
    }

    /**
     * What a view knows of itself.
     *
     * @param entries    entries held
     * @param maxEntries most entries it may hold
     * @param unreadable how many times an entry was left out since the view opened: the predicate threw on
     *                   it, or its key or value cannot be read here
     * @param staleFor   how long the view has been {@link State#STALE}, zero otherwise
     * @param cause      why it is {@link State#CLOSED}; {@code null} after {@link QueryCache#close}, and before
     */
    public record Status(
            State state, int entries, int maxEntries, long unreadable, Duration staleFor, LegioException cause) {}

    /** Where a view takes its entries: calls the follower until the registration is closed. */
    @FunctionalInterface
    public interface Source<K, V> {
        MapRegistration follow(MapFollower<K, V> follower);
    }

    private static final Cleaner CLEANER = Cleaner.create();

    /** Everything but this handle, which it must not know: the handle can then be found unreachable. */
    private final View<K, V> view;

    private final Cleaner.Cleanable forgotten;

    private QueryCache(View<K, V> view) {
        this.view = view;
        this.forgotten = CLEANER.register(this, view::forget);
    }

    /** As {@link #open(String, LegioMap, MapPredicate, int)}, with {@link #DEFAULT_MAX_ENTRIES}. */
    public static <K, V> QueryCache<K, V> open(String name, LegioMap<K, V> map, MapPredicate predicate) {
        return open(name, map, predicate, DEFAULT_MAX_ENTRIES);
    }

    /**
     * Opens a view of the entries of {@code map} that match {@code predicate}. Returns once the cluster knows
     * it; the entries come after, see {@link #awaitReady}.
     *
     * @throws IllegalArgumentException if the predicate cannot be read
     * @throws LegioException if the map is encrypted, or the cluster did not answer
     * @throws io.fginc.legio.api.UnsupportedCapabilityException if the server is too old
     */
    public static <K, V> QueryCache<K, V> open(
            String name, LegioMap<K, V> map, MapPredicate predicate, int maxEntries) {
        Objects.requireNonNull(map, "map");
        Objects.requireNonNull(predicate, "predicate");
        return open(name, maxEntries, follower -> map.follow(predicate, follower));
    }

    /**
     * Opens a view on another source, such as a member's map with a condition written in Java:
     *
     * <pre>{@code
     * LegioMap<String, Order> orders = node.memberMap("orders");
     * var large = QueryCache.<String, Order>open("large", 50_000, f -> orders.follow((id, o) -> o.amount() > 1000, f));
     * }</pre>
     */
    public static <K, V> QueryCache<K, V> open(String name, int maxEntries, Source<K, V> source) {
        Objects.requireNonNull(source, "source");
        if (name == null || name.isBlank()) throw new IllegalArgumentException("Expected a name");
        if (maxEntries < 1) throw new IllegalArgumentException("Expected at least one entry");
        View<K, V> view = new View<>(name, maxEntries);
        view.opened(source.follow(view));
        return new QueryCache<>(view);
    }

    public String name() {
        return view.name;
    }

    public State state() {
        return view.state();
    }

    public Status status() {
        return view.status();
    }

    /**
     * Waits until the view is {@link State#READY}.
     *
     * @return false if it is not after {@code timeout}
     * @throws IllegalStateException if the view is closed, or closes meanwhile
     */
    public boolean awaitReady(Duration timeout) throws InterruptedException {
        return view.awaitReady(timeout);
    }

    /**
     * The value of a key, or {@code null} when it does not match.
     *
     * @throws IllegalStateException if the view is loading or closed
     */
    public V get(K key) {
        return view.get(key);
    }

    /** As {@link #get}. */
    public boolean containsKey(K key) {
        return view.get(key) != null;
    }

    /** How many entries match; as {@link #get}. */
    public int size() {
        return view.size();
    }

    /** A copy of the whole view, that no longer changes; as {@link #get}. */
    public Map<K, V> entries() {
        return view.entries();
    }

    /** Stops the updates on every member and frees the entries. Closing twice does nothing. */
    @Override
    public void close() {
        view.close(null);
        forgotten.clean();
    }

    @Override
    public String toString() {
        return "QueryCache " + view.name + " " + status();
    }
}
