package io.fginc.legio.internal.data;

import io.fginc.legio.MapConfig;
import io.fginc.legio.MapStats;
import io.fginc.legio.Member;
import io.fginc.legio.NearCacheStats;
import io.fginc.legio.api.Consistency;
import io.fginc.legio.api.LegioException;
import io.fginc.legio.spi.Versioned;
import java.util.List;
import java.util.concurrent.CompletableFuture;

/** What the public {@code LegioMap} needs from the data layer: operations on serialized keys and values. */
public interface Maps {

    /**
     * Value and flag returned by an operation; their meaning depends on the operation.
     *
     * @param epoch the epoch of the primary that answered, as numbered in its event stream
     *              ({@link EventSink#reset}); 0 when unknown (a member of the previous generation)
     * @param cacheMillis maximum near-cache age of a returned value from the start of the read,
     *                    0 when unknown (do not cache), Long.MAX_VALUE when unlimited
     */
    record Result(byte[] value, boolean flag, long epoch, long cacheMillis) {

        public Result(byte[] value, boolean flag) {
            this(value, flag, 0, 0);
        }
    }

    record KeyValue(byte[] key, byte[] value) implements io.fginc.legio.spi.QueryStore.Entry {}

    /**
     * Where a page of a map starts: in {@code partition}, after the key {@code after} in the order
     * of key bytes ({@link java.util.Arrays#compareUnsigned}), or at the partition's first key when
     * {@code after} is {@code null}. {@link #START} is the first page.
     */
    record Cursor(int partition, byte[] after) {
        public static final Cursor START = new Cursor(0, null);

        public Cursor {
            if (partition < 0) throw new IllegalArgumentException("partition < 0: " + partition);
        }
    }

    /**
     * Live entries of a map in partition order, then key order; {@code next} is {@code null} after
     * the last page. {@code after.get(i)} is where a page right after the {@code i}-th entry starts:
     * it names the stored key, which a layer that changes the keys (encryption) keeps.
     */
    record EntryPage(List<KeyValue> entries, List<Cursor> after, Cursor next) {
        public EntryPage {
            if (entries.size() != after.size()) throw new IllegalArgumentException("One cursor per entry");
        }
    }

    /** An operation with a {@link Consistency} level that fewer copies than required confirmed. */
    final class NotEnoughCopiesException extends LegioException {

        private static final long serialVersionUID = 1L;

        private final boolean applied;
        private final boolean refused;

        NotEnoughCopiesException(Consistency level, int partition, DataMessages.Unavailable answer) {
            super(level + " requires " + answer.required() + " copies of partition " + partition + ", "
                    + answer.confirmed() + " confirmed"
                    + (answer.refusal().isEmpty() ? "" : " (a copy refused: " + answer.refusal() + ")")
                    + (answer.applied() ? "; operation may have been partially applied" : "; nothing was written"));
            this.applied = answer.applied();
            this.refused = !answer.refusal().isEmpty();
        }

        /** Whether the primary applied the write. */
        public boolean applied() {
            return applied;
        }

        /** Whether a copy refused the write for a reason that trying again does not change. */
        public boolean refused() {
            return refused;
        }
    }

    /** The cluster takes no write for now, during a backup for example. Nothing was written. */
    final class ReadOnlyException extends LegioException {

        private static final long serialVersionUID = 1L;

        static final String REASON = "Cluster is PASSIVE (read-only)";

        ReadOnlyException() {
            super(REASON);
        }
    }

    /** A write with a consistency level reached its primary late, after a newer version of the entry. */
    final class SupersededException extends LegioException {

        private static final long serialVersionUID = 1L;

        SupersededException(String map) {
            super("A newer version superseded this write to " + map);
        }
    }

    /** What an operation returned for one key of a batch. */
    record KeyResult(byte[] key, byte[] value, boolean flag) {}

    /**
     * Turns serialized entry processors into code on this member; the API installs it (Java by
     * default). Called on the primary, outside the partition lock for {@link #prepare}.
     */
    interface Processors {

        /** Deserializes a processor once, to run on one key or many. */
        Processor prepare(byte[] processor) throws Exception;

        /** Serializes an exception thrown by user code; never {@code null}. */
        byte[] encodeError(Throwable error);
    }

    /** A processor ready to run; called under the partition lock: it must not wait or call the cluster. */
    @FunctionalInterface
    interface Processor {

        /**
         * @param key   the serialized key
         * @param value the live serialized value, {@code null} when the key is absent or expired
         */
        Processed process(byte[] key, byte[] value) throws Exception;
    }

    /**
     * What a processor did.
     *
     * @param result  its serialized result, {@code null} for a null result
     * @param changed whether it set or removed the value
     * @param value   the new serialized value when changed, {@code null} for a removal
     * @param ttl     the new value's time to live in milliseconds: {@link MapOperation#DEFAULT_TTL}
     *                for the map's, 0 for none
     */
    record Processed(byte[] result, boolean changed, byte[] value, long ttl) {

        /** A value written with the map's time to live. */
        public Processed(byte[] result, boolean changed, byte[] value) {
            this(result, changed, value, MapOperation.DEFAULT_TTL);
        }
    }

    /**
     * Turns the external stores of the maps ({@link io.fginc.legio.MapStoreConfig}) into calls on
     * serialized keys and values; the API installs it. Called on the primary.
     */
    interface Stores {

        /** The store behind {@code map}; {@code null} when it has none. */
        Store of(String map);
    }

    /**
     * The external store of one map, on serialized keys and values (the stored bytes: keys as the
     * members hold them, values sealed for an encrypted map). Every method may block and throw.
     */
    interface Store {

        /** The stored value, {@code null} when absent. */
        byte[] load(byte[] key) throws Exception;

        /** The stored values of {@code keys}, in the same order, {@code null} for an absent one. */
        List<byte[]> loadAll(List<byte[]> keys) throws Exception;

        /** Every key of the store. */
        List<byte[]> loadAllKeys() throws Exception;

        void store(byte[] key, byte[] value) throws Exception;

        void delete(byte[] key) throws Exception;

        void storeAll(List<KeyValue> entries) throws Exception;

        void deleteAll(List<byte[]> keys) throws Exception;
    }

    /**
     * Loads every key of the map's external store into the map, on the keys' primaries, leaving
     * the keys the map already holds as they are; returns the number of keys the store listed.
     *
     * @throws io.fginc.legio.api.LegioException when the map has no store on this member, or the store failed
     */
    long loadAll(String map);

    /**
     * Loads {@code keys} from the map's external store, on their primaries: those the map does not hold, or,
     * with {@code replace}, all of them. A value written during the load, or waiting to be written to the
     * store, is kept: it is newer than the one read there. A key the store lacks stays as it is. Returns how
     * many of the keys the map holds in the end.
     *
     * @throws io.fginc.legio.api.LegioException when the map has no store, or the store failed; other keys may
     *         have been loaded
     */
    default long loadAll(String map, List<byte[]> keys, boolean replace) {
        return invokeAll(null, map, keys, new MapOperation.Load(replace)).stream()
                .filter(KeyResult::flag)
                .count();
    }

    /**
     * Drops every entry of the map from memory, one {@link MapOperation.Evict} each, and leaves the external
     * store and its pending writes as they are. An entry added during the run may stay.
     */
    default void evictAll(String map) {
        invokeOnEntries(null, map, new MapOperation.Evict());
    }

    /**
     * Writes to the map's external store what waits for its write delay. When it returns, every write answered
     * before the call, sent by any member, was accepted by the store, or a later value of its key was. Returns
     * at once when nothing can wait: no store, or one written to with each change.
     *
     * @throws io.fginc.legio.api.LegioException when the store refused a write, or when a partition could not
     *         confirm its own within {@code operationTimeout} without progress; what was not stored stays queued
     */
    default void flush(String map) {
        throw new LegioException("Map '" + map + "' has no external store here");
    }

    /**
     * The rule of one reserved map to settle two copies of an entry, after a network cut or a move:
     * positive when {@code a} is kept, negative when {@code b} is, zero for the latest write. A removal
     * is always settled by the latest write. Called under the partition lock: must not wait.
     */
    @FunctionalInterface
    interface Precedence {
        int compare(byte[] a, byte[] b);
    }

    /**
     * Runs the maps' conflict resolvers on stored bytes on this member; the API installs it (Java by
     * default). Called under the partition lock: must not wait.
     */
    @FunctionalInterface
    interface Resolvers {

        /**
         * The value {@code map}'s resolver keeps for two live, differing versions of {@code key}:
         * {@code older.value()} or {@code newer.value()}, the same array, when it equals that
         * version's value (the newer when it equals both), else the bytes of the new value.
         *
         * @throws Exception when a value cannot be read, or the resolver fails
         */
        byte[] resolve(String map, byte[] key, Versioned older, Versioned newer) throws Exception;
    }

    /** Class-filtered decoding on a primary and encoding failures for the caller. */
    interface QueryCodec {
        Object decode(byte[] query) throws Exception;

        byte[] encodeError(Throwable error);
    }

    /**
     * What a query returned: the items of every partition, in partition order, or the exception it
     * threw on a member ({@code error}, serialized by {@link QueryCodec#encodeError}; items then partial).
     */
    record QueryResult(List<byte[]> items, byte[] error) {}

    /** Runs {@code operation} on the key's primary, retrying until {@code operationTimeout}. */
    default Result invoke(String map, byte[] key, MapOperation operation) {
        return invoke(null, map, key, operation);
    }

    /** Null keeps the original best-effort synchronous backup policy. */
    Result invoke(Consistency level, String map, byte[] key, MapOperation operation);

    /**
     * Reads the value of {@code key} on its primary, never from a copy kept in this JVM (near
     * cache): the read a conditional write is decided on.
     */
    default Result readPrimary(Consistency level, String map, byte[] key) {
        return invoke(level, map, key, new MapOperation.Get());
    }

    /** A CAS loop must never interpret a lost response to an applied write as contention. */
    default Result invokeConditional(String map, byte[] key, MapOperation operation) {
        return invoke(map, key, operation);
    }

    /**
     * Listens to the changes of a map. Map-wide: returns once every data member registered the
     * subscription, then each primary sends the events of its partitions. Local: the events of the
     * partitions this member is primary for, without network.
     *
     * @param includeValues send the old and new values with each event
     * @throws io.fginc.legio.api.LegioException when a data member did not register it within {@code operationTimeout}
     */
    Subscription subscribe(String map, boolean local, boolean includeValues, EventSink sink);

    /**
     * Listens, map-wide, to the changes {@code filter} selects, as {@link #subscribe(String, boolean,
     * boolean, EventSink)} does for all of them. Each primary applies the filter before it queues an
     * event: what it leaves out is neither sent nor reported lost.
     *
     * @throws io.fginc.legio.api.LegioException also when a data member cannot run the filter
     */
    default Subscription subscribe(String map, EventFilter filter, boolean includeValues, EventSink sink) {
        throw new LegioException("Map '" + map + "' takes no filtered listener here");
    }

    /** Which changes of a map a subscription gets, decided by the primary of each key. */
    sealed interface EventFilter {

        /** The changes of one key, given as the members store it. */
        record Key(byte[] key) implements EventFilter {}

        /**
         * The changes of the set of entries that match a predicate, seen as a map of its own: an entry
         * that starts to match is {@link EventType#ADDED}, one that no longer matches is
         * {@link EventType#REMOVED}, and the value that does not match is left out.
         *
         * @param predicate serialized, read by {@link EventPredicates#prepare}
         */
        record Matching(byte[] predicate) implements EventFilter {}
    }

    /**
     * Turns the serialized predicates of {@link EventFilter.Matching} into code on this member; the
     * API installs it. The keys and values are decoded once per change, whatever the number of
     * predicates tested on it.
     */
    interface EventPredicates {

        /** Deserializes a predicate once, for every change it will be tested on. */
        EventPredicate prepare(byte[] predicate) throws Exception;

        Object key(byte[] key) throws Exception;

        Object value(byte[] value) throws Exception;
    }

    /** Called under the partition lock: it must not wait or call the cluster. */
    @FunctionalInterface
    interface EventPredicate {
        boolean test(Object key, Object value) throws Exception;
    }

    /** Kinds of map events. */
    enum EventType {
        ADDED,
        UPDATED,
        REMOVED,
        EXPIRED,
        EVICTED
    }

    /**
     * One change of an entry, serialized.
     *
     * @param oldValue the value before, {@code null} when absent or not requested
     * @param newValue the value after, {@code null} when removed or not requested
     */
    record Event(EventType type, byte[] key, byte[] oldValue, byte[] newValue) {}

    /** Receives a subscription's events, in order per key, one call at a time. */
    interface EventSink {
        void event(Event event);

        /**
         * Events of partition {@code partition} were lost (a primary failed before sending them,
         * or a subscriber's queue overflowed); {@code count} of them, -1 when unknown.
         */
        void lost(int partition, long count);

        /**
         * The entries of partition {@code partition} may have changed without events: the map was
         * cleared, or a new primary does not hold changes this subscription was told about (written
         * by a primary that crashed before replicating them). Events go on as before; what was
         * learned from earlier ones may be wrong. Also called when the stream starts, and at each
         * new primary even when nothing seems lost. Nothing to do for a listener that does not keep
         * state; a cache drops the partition, and ignores answers of primaries of an earlier epoch.
         *
         * @param epoch the epoch of the partition's stream from now on: the primary's, as
         *              {@link Result#epoch()} gives it
         */
        default void reset(int partition, long epoch) {}

        /**
         * The entry of {@code key} keeps its value and expires sooner than it did when it was read.
         * Nothing to do for a listener; a cache that bounded its copy by the earlier deadline drops it.
         * A deadline moved later is not told: a copy that expires too soon is only read again. A map-wide
         * subscription gets it in the order of the events, a local one does not get it.
         */
        default void expiresSooner(byte[] key) {}
    }

    /**
     * Follows the entries of {@code map} that {@code filter} selects: their state, then each change of it,
     * without a gap in between. The sink is told of every partition when it starts.
     *
     * @throws io.fginc.legio.api.LegioException as {@link #subscribe(String, EventFilter, boolean, EventSink)}
     */
    default Subscription follow(String map, EventFilter.Matching filter, FollowSink sink) {
        throw new LegioException("Map '" + map + "' cannot be followed here");
    }

    /**
     * Receives what a {@link #follow} tells, serialized, one call at a time; as
     * {@link io.fginc.legio.api.MapFollower}, which says what each call means.
     */
    interface FollowSink {
        void entry(int partition, byte[] key, byte[] value);

        void removed(int partition, byte[] key);

        /** The predicate failed on the entry, which is left out. */
        void unreadable(int partition, byte[] key);

        void stale(int partition);

        void loaded(int partition, int remaining);

        void end(LegioException cause);
    }

    /** An active subscription; closing it stops the events. */
    interface Subscription extends AutoCloseable {
        @Override
        void close();
    }

    /**
     * Runs {@code operation} on each key (duplicates once), on its primary: one request per member
     * holding primaries of these keys, each key atomic on its own. A key whose member fails before
     * answering is tried again on its primary until {@code operationTimeout}, so a write may apply
     * twice. Results in no particular order.
     */
    List<KeyResult> invokeAll(Consistency level, String map, List<byte[]> keys, MapOperation operation);

    /**
     * Runs {@code operation} on every live entry of the map, on its primary, as with
     * {@link #invokeAll}: each partition is visited once on its primary of the moment; an entry
     * removed before its turn is skipped, one added during the run may or may not be visited.
     */
    List<KeyResult> invokeOnEntries(Consistency level, String map, MapOperation operation);

    /**
     * Runs {@code operation} on every live entry {@code selection} chooses, on its primary, one request per
     * member at a time. An entry is chosen from what its primary holds, then tested again under the
     * partition lock, right before the operation, so that no other write comes in between. Each partition
     * is visited once; an entry that starts to match during the run may or may not be visited.
     *
     * <p>Never sent again once a member may have run it. A run that stops for any reason after a part of it
     * was applied, or may have been, throws {@link io.fginc.legio.api.UnknownOutcomeException}; any other
     * {@link LegioException} means that nothing changed.
     *
     * @param selection serialized, read by {@link Selections#prepare}
     * @param operation {@link MapOperation.Delete} or {@link MapOperation.Process}
     */
    default Matched invokeOnMatches(Consistency level, String map, byte[] selection, MapOperation operation) {
        throw new LegioException("Map '" + map + "' takes no operation on a predicate here");
    }

    /**
     * What {@link #invokeOnMatches} did.
     *
     * @param ran     entries the operation ran on
     * @param results what it returned, for the entries where it returned something
     * @param failed  entries left unchanged because the predicate or the processor threw
     * @param errors  the first exceptions, serialized
     */
    record Matched(long ran, List<KeyResult> results, long failed, List<byte[]> errors) {}

    /** Turns the serialized conditions of {@link #invokeOnMatches} into code on this member; the API installs it. */
    interface Selections {

        /** Deserializes a condition once, for every entry it will be tested on. */
        Selection prepare(byte[] selection) throws Exception;

        /** Serializes an exception thrown by user code; never {@code null}. */
        byte[] encodeError(Throwable error);
    }

    /** Which entries an operation is for. */
    interface Selection {

        /** The condition as {@link io.fginc.legio.spi.QueryStore#plan} takes it, to look for candidates in the indexes. */
        Object condition();

        /** Called under the partition lock too: it must not wait or call the cluster. */
        boolean test(byte[] key, byte[] value) throws Exception;
    }

    /**
     * Runs a serialized query on every partition of the map, each on its primary of the moment,
     * once: one request per data member, a partition that moved asked again of its new primary
     * until {@code operationTimeout}.
     */
    QueryResult query(String map, byte[] query);

    long size(String map);

    /**
     * Every live entry, copied from every member page by page ({@link #page}): the whole map in
     * this JVM.
     */
    List<KeyValue> entries(String map);

    /**
     * The next live entries of the map from {@code from}, at most {@code limit}, in partition order
     * then in the order of key bytes; each partition is read on its primary of the moment. An entry
     * present from the first page to the last is returned exactly once; one written or removed in
     * between may or may not be. The default reads {@link #entries} and takes them in key order, as
     * if the map had one partition.
     */
    default EntryPage page(String map, Cursor from, int limit) {
        if (limit < 1) throw new IllegalArgumentException("limit < 1: " + limit);
        List<KeyValue> sorted = entries(map).stream()
                .filter(kv -> from.after() == null || java.util.Arrays.compareUnsigned(kv.key(), from.after()) > 0)
                .sorted((a, b) -> java.util.Arrays.compareUnsigned(a.key(), b.key()))
                .toList();
        List<KeyValue> page = from.partition() > 0 ? List.of() : sorted.subList(0, Math.min(limit, sorted.size()));
        List<Cursor> after = page.stream().map(kv -> new Cursor(0, kv.key())).toList();
        return new EntryPage(List.copyOf(page), after, page.size() < sorted.size() ? after.getLast() : null);
    }

    /**
     * Sets each key to its value ({@link MapOperation.Set} with the map's time to live), on its
     * primary: grouped by partition and by member, each key atomic on its own. Like a single
     * {@code set}, a key whose answer was lost is sent again without a level, which writes nothing
     * twice when the first attempt applied. The default sets the keys one by one.
     */
    default void setAll(Consistency level, String map, List<KeyValue> entries) {
        for (KeyValue kv : entries) {
            invoke(level, map, kv.key(), new MapOperation.Set(kv.value(), MapOperation.DEFAULT_TTL));
        }
    }

    /**
     * {@link #invoke} that keeps no thread while another member works. Call it on a thread that may
     * wait: when this member is the primary, the operation runs on it, with its lock, its external store
     * and its backups. The future completes on a thread that may wait too, never on one of the
     * transport, and fails with what {@link #invoke} throws, possibly inside a {@link
     * java.util.concurrent.CompletionException}. Nothing cancels an operation already sent.
     */
    CompletableFuture<Result> invokeAsync(Consistency level, String map, byte[] key, MapOperation operation);

    /** {@link #readPrimary}, as {@link #invokeAsync} is to {@link #invoke}. */
    default CompletableFuture<Result> readPrimaryAsync(Consistency level, String map, byte[] key) {
        return invokeAsync(level, map, key, new MapOperation.Get());
    }

    /** {@link #setAll}, as {@link #invokeAsync} is to {@link #invoke}. */
    CompletableFuture<Void> setAllAsync(Consistency level, String map, List<KeyValue> entries);

    void clear(String map);

    /**
     * Removes an object of the cluster, so that no copy brings its entries back: those of a map, or those of one
     * object in a reserved map declared with {@link io.fginc.legio.internal.partition.Floors#declare}.
     *
     * @param object names the object in a declared map, empty for a whole map
     * @param spread whether it has entries in every partition; else it is the one entry of key {@code object}
     * @return whether it had a live entry
     * @throws io.fginc.legio.api.UnknownOutcomeException when some partitions did not answer in time
     */
    default boolean destroy(String map, byte[] object, boolean spread) {
        throw new UnsupportedOperationException();
    }

    /** Fails unless every data member knows what a destruction is and would accept one of {@code map}. */
    default void requireDestruction(String map) {
        throw new UnsupportedOperationException();
    }

    /** One object of a declared map: its live entries, and their key and value bytes. */
    record ObjectCount(byte[] object, long entries, long bytes) {}

    /** @param complete whether every partition was counted */
    record ObjectCounts(boolean complete, List<ObjectCount> objects) {}

    /** The objects of a declared map, or the one that {@code object} names if not {@code null}. */
    default ObjectCounts objects(String map, byte[] object) {
        throw new UnsupportedOperationException();
    }

    /** This member's figures for the map. */
    MapStats localStats(String map);

    /** The figures of every data member, summed. */
    MapStats stats(String map);

    /** The figures of the map's near cache in this JVM; {@link NearCacheStats#EMPTY} without one. */
    default NearCacheStats nearCacheStats(String map) {
        return NearCacheStats.EMPTY;
    }

    /** Keys of the live entries in the partitions this node is primary for, read from its memory. */
    List<byte[]> localKeys(String map);

    /** The partition of the serialized {@code key} in {@code map}, as the members place it. */
    int partitionOf(String map, byte[] key);

    /** The primary of {@code partition} in this node's table; {@code null} when it has none. */
    Member primary(int partition);

    /**
     * Whether this member sees at least the map's {@link MapConfig#minClusterSize()} data members;
     * true for a map without one.
     */
    boolean hasQuorum(String map);
}
