package io.fginc.legio.api;

import java.util.Set;

/**
 * Operations a connection may lack because its server is older than the application. A name carries
 * its version, as in {@code map-put-if-absent-ttl/1}. An operation without a capability belongs to the
 * base protocol: every compatible server offers it, so it needs no check.
 *
 * <pre>{@code
 * boolean reserved = legio.capabilities().contains(Capabilities.MAP_PUT_IF_ABSENT_TTL)
 *         ? sessions.putIfAbsent(id, owner, Duration.ofMinutes(5))
 *         : sessions.putIfAbsent(id, owner);
 * }</pre>
 *
 * Checking first is optional: a missing operation throws {@link UnsupportedCapabilityException} and
 * changes nothing. An unknown name in {@link Legio#capabilities()} comes from a newer server: ignore it.
 */
public final class Capabilities {
    private Capabilities() {}

    /** {@link LegioMap#putIfAbsent(Object, Object, java.time.Duration)}. */
    public static final String MAP_PUT_IF_ABSENT_TTL = "map-put-if-absent-ttl/1";

    /** {@link LegioQueue#offer(Object, java.time.Duration)}. */
    public static final String QUEUE_OFFER_WAIT = "queue-offer-wait/1";

    /** {@link LegioSet#contains(Object)}. */
    public static final String SET_CONTAINS = "set-contains/1";

    /** {@link LegioSet#size()}. */
    public static final String SET_SIZE = "set-size/1";

    /** The operations of a {@link CounterSession}. */
    public static final String COUNTER_SESSION = "counter-session/1";

    /** {@link LegioMap#addEntryListener}, for the whole map, one key or a predicate. */
    public static final String MAP_ENTRY_LISTENER = "map-entry-listener/1";

    /** {@link LegioMap#setTtl(Object, java.time.Duration)}. */
    public static final String MAP_SET_TTL = "map-set-ttl/1";

    /**
     * The writes with a maximum idle time per entry:
     * {@link LegioMap#put(Object, Object, java.time.Duration, java.time.Duration)} and
     * {@link LegioMap#putIfAbsent(Object, Object, java.time.Duration, java.time.Duration)}.
     */
    public static final String MAP_MAX_IDLE = "map-max-idle/1";

    /** Every operation of {@link LegioMultiMap}. */
    public static final String MULTIMAP = "multimap/1";

    /** {@link LegioMap#removeAll(MapPredicate)}. */
    public static final String MAP_REMOVE_ALL_PREDICATE = "map-remove-all-predicate/1";

    /** {@link LegioMap#executeOnEntries(Compute.Processor, MapPredicate)}. */
    public static final String MAP_EXECUTE_ON_ENTRIES = "map-execute-on-entries/1";

    /**
     * {@link Coordination#drainPermits(String)}, {@link Coordination#increasePermits(String, int)} and
     * {@link Coordination#reducePermits(String, int)}.
     */
    public static final String CP_SEMAPHORE_PERMITS = "cp-semaphore-permits/1";

    /** {@link Legio#atomicReference(String)} and every operation of {@link LegioReference}. */
    public static final String ATOMIC_REFERENCE = "atomic-reference/1";

    /** {@link LegioTopic#publishAll(java.util.List)} and {@link LegioTopic#publishAllAsync(java.util.List)}. */
    public static final String TOPIC_PUBLISH_ALL = "topic-publish-all/1";

    /** {@link Compute#schedule(String, Schedule, Compute.Task)}. */
    public static final String SCHEDULE = "schedule/1";

    /** Detached task submission, tracking and conditional result disposal. */
    public static final String DURABLE_TASKS = "durable-tasks/1";

    /** {@link Compute#runs(String)}. */
    public static final String SCHEDULE_RUNS = "schedule-runs/1";

    /** Every operation of {@link LegioRingBuffer}. */
    public static final String RINGBUFFER = "ringbuffer/1";

    /** {@link LegioEntries#addEntryListener} of a replicated map, for the whole map, one key or a predicate. */
    public static final String REPLICATED_ENTRY_LISTENER = "replicated-entry-listener/1";

    /** {@link LegioQueue#addItemListener}. */
    public static final String QUEUE_ITEM_LISTENER = "queue-item-listener/1";

    /** {@link LegioSet#addItemListener}. */
    public static final String SET_ITEM_LISTENER = "set-item-listener/1";

    /** {@link LegioMap#evict(Object)} and {@link LegioMap#evictAll()}. */
    public static final String MAP_EVICT = "map-evict/1";

    /** {@link LegioMap#putTransient(Object, Object)}, with a lifetime or not. */
    public static final String MAP_PUT_TRANSIENT = "map-put-transient/1";

    /** {@link LegioMap#flush()}. */
    public static final String MAP_FLUSH = "map-flush/1";

    /** {@link LegioMap#loadAll(java.util.Set, boolean)}. */
    public static final String MAP_LOAD_KEYS = "map-load-keys/1";

    /**
     * {@link SessionMap#putIfAbsent}, {@link SessionMap#set} and {@link SessionMap#delete}, with their
     * {@code map…} forms in {@link Coordination}.
     */
    public static final String CP_MAP_WRITES = "cp-map-writes/1";

    /** {@link LegioMap#follow}. */
    public static final String MAP_FOLLOW = "map-follow/1";

    /** {@link Legio#countDownLatch(String)} and every operation of {@link LegioCountDownLatch}. */
    public static final String COUNT_DOWN_LATCH = "count-down-latch/1";

    /** Every operation of {@link LegioList}. */
    public static final String LIST = "list/1";

    /** {@link Legio#objects()} and every operation of {@link DistributedObjects}. */
    public static final String OBJECTS = "objects/1";

    /** Everything this version offers. */
    public static final Set<String> CURRENT = Set.of(
            MAP_PUT_IF_ABSENT_TTL,
            QUEUE_OFFER_WAIT,
            SET_CONTAINS,
            SET_SIZE,
            COUNTER_SESSION,
            MAP_ENTRY_LISTENER,
            MAP_SET_TTL,
            MAP_MAX_IDLE,
            MULTIMAP,
            MAP_REMOVE_ALL_PREDICATE,
            MAP_EXECUTE_ON_ENTRIES,
            CP_SEMAPHORE_PERMITS,
            ATOMIC_REFERENCE,
            TOPIC_PUBLISH_ALL,
            SCHEDULE,
            SCHEDULE_RUNS,
            DURABLE_TASKS,
            RINGBUFFER,
            REPLICATED_ENTRY_LISTENER,
            QUEUE_ITEM_LISTENER,
            SET_ITEM_LISTENER,
            MAP_EVICT,
            MAP_PUT_TRANSIENT,
            MAP_FLUSH,
            MAP_LOAD_KEYS,
            MAP_FOLLOW,
            COUNT_DOWN_LATCH,
            LIST,
            CP_MAP_WRITES,
            OBJECTS);
}
