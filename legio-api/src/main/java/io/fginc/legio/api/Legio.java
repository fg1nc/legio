package io.fginc.legio.api;

/** The same application contract for an embedded member and an HTTP client. */
public interface Legio extends AutoCloseable, Services {
    /// Looks up a local view implemented by this member or client. A missing service
    /// does not affect the availability of the other views.
    default <T> java.util.Optional<T> service(Class<T> contract) {
        return java.util.Optional.empty();
    }

    /// The optional operations available through this connection, named in [Capabilities]. A client asks
    /// its server; with several servers, one of those that are ready.
    ///
    /// @throws LegioException if no server answers
    default java.util.Set<String> capabilities() {
        return Capabilities.CURRENT;
    }

    Compute compute();

    Coordination openSession(java.time.Duration lease) throws java.io.IOException, InterruptedException;

    /** Open a partitioned text map. A view lives only as long as its owner. */
    LegioMap<String, String> map(String name);

    /** Select a threshold for single-key and batch operations. Null selects the cluster default.
     * Size, clear and page are cluster-wide operations independent of this threshold. */
    LegioMap<String, String> map(String name, Consistency level);

    default <K, V> LegioMap<K, V> map(String name, Codec<K> keys, Codec<V> values) {
        return map(name, keys, values, null);
    }

    default <K, V> LegioMap<K, V> map(String name, Codec<K> keys, Codec<V> values, Consistency level) {
        return new EncodedMap<>(map(name, level), keys, values);
    }

    /** Local copy on the contacted member. Updates propagate asynchronously. */
    LegioEntries<String, String> replicatedMap(String name);

    default <K, V> LegioEntries<K, V> replicatedMap(String name, Codec<K> keys, Codec<V> values) {
        return new EncodedEntries<>(replicatedMap(name), keys, values);
    }

    /**
     * Opens a text multimap: several values under one key. Its name does not collide with the maps.
     *
     * @throws UnsupportedCapabilityException without {@link Capabilities#MULTIMAP}. A client reports it on the
     *                                        first operation
     */
    default LegioMultiMap<String, String> multiMap(String name) {
        throw new UnsupportedCapabilityException(Capabilities.MULTIMAP, null);
    }

    /** The same multimap for other types: equal values must give the same text. */
    default <K, V> LegioMultiMap<K, V> multiMap(String name, Codec<K> keys, Codec<V> values) {
        return new EncodedMultiMap<>(multiMap(name), keys, values);
    }

    /**
     * The atomic text reference {@code name}, kept by the CP members and shared by the whole cluster.
     * The cluster needs CP members, and an HTTP client needs the operator token.
     *
     * @throws UnsupportedCapabilityException without {@link Capabilities#ATOMIC_REFERENCE}. A client may
     *     learn it at the first operation only.
     * @throws IllegalStateException if the cluster has no CP members; a client learns it at the first
     *     operation
     */
    default LegioReference<String> atomicReference(String name) {
        throw new UnsupportedCapabilityException(Capabilities.ATOMIC_REFERENCE, null);
    }

    /** The same reference with typed values. {@link LegioReference} says what the codec must respect. */
    default <T> LegioReference<T> atomicReference(String name, Codec<T> codec) {
        return LegioReference.encoded(atomicReference(name), codec);
    }

    /**
     * Opens a text ring buffer: a bounded log read by sequence. The first element added fixes its capacity,
     * which every later handle must repeat.
     *
     * @param capacity elements kept, from 1 to {@link LegioRingBuffer#MAX_CAPACITY}
     * @throws UnsupportedCapabilityException without {@link Capabilities#RINGBUFFER}. A client reports it on the
     *                                        first operation
     */
    default LegioRingBuffer<String> ringBuffer(String name, int capacity) {
        throw new UnsupportedCapabilityException(Capabilities.RINGBUFFER, null);
    }

    /** The same ring buffer for elements of another type. */
    default <E> LegioRingBuffer<E> ringBuffer(String name, int capacity, Codec<E> codec) {
        return new EncodedRingBuffer<>(ringBuffer(name, capacity), codec);
    }

    /**
     * The latch {@code name}, kept by the CP members and shared by the whole cluster. The cluster needs
     * CP members, and an HTTP client needs the operator token.
     *
     * @throws UnsupportedCapabilityException without {@link Capabilities#COUNT_DOWN_LATCH}. A client may
     *     learn it at the first operation only.
     * @throws IllegalStateException if the cluster has no CP members; a client learns it at the first
     *     operation
     */
    default LegioCountDownLatch countDownLatch(String name) {
        throw new UnsupportedCapabilityException(Capabilities.COUNT_DOWN_LATCH, null);
    }

    /**
     * Opens a text list, read and changed by index. Its name does not collide with the maps.
     *
     * @throws UnsupportedCapabilityException without {@link Capabilities#LIST}. A client reports it on the
     *                                        first operation
     */
    default LegioList<String> list(String name) {
        throw new UnsupportedCapabilityException(Capabilities.LIST, null);
    }

    /** The same list for elements of another type. */
    default <E> LegioList<E> list(String name, Codec<E> codec) {
        return new EncodedList<>(list(name), codec);
    }

    /**
     * Lists, measures and destroys the named objects of the cluster, of every type. An HTTP client needs the
     * operator token.
     *
     * @throws UnsupportedCapabilityException without {@link Capabilities#OBJECTS}. A client reports it on the
     *                                        first operation
     */
    default DistributedObjects objects() {
        throw new UnsupportedCapabilityException(Capabilities.OBJECTS, null);
    }

    /** Release the resource opened by the caller. Closing a client never stops a server. */
    @Override
    void close();
}
