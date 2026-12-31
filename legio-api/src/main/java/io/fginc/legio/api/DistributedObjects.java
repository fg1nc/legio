package io.fginc.legio.api;

import java.util.List;
import java.util.Map;
import java.util.TreeMap;

/**
 * Lists, measures and destroys the named objects of the cluster. Get it with {@link Legio#objects()}, the
 * same way on a member and on an HTTP client.
 *
 * <pre>{@code
 * for (var object : legio.objects().list(DistributedObjects.QUEUE).objects()) {
 *     long elements = legio.objects().statistics(object).cluster().get("elements");
 *     System.out.println(object.name() + ": " + elements);
 * }
 * legio.objects().destroy(DistributedObjects.QUEUE, "orders-2026");
 * }</pre>
 *
 * <p><b>Objects.</b> An object has a type and a name: two objects of different types may share a name. An object
 * exists while it holds something. Opening a handle creates nothing, and destroying an empty object changes
 * nothing. The types below are those of this version. A client may meet others, from a newer server.
 *
 * <p><b>Destruction.</b> {@link #destroy} removes the content of one object, on every member and on disk. It
 * cannot be undone. A member that restarts on its disk does not bring the content back, nor does one that was cut
 * off for less than {@code tombstoneTtl} (10 minutes by default). After a longer cut, a member that kept running
 * can bring entries of a map, a queue, a topic, a list, a multimap or a ring buffer back: call {@link #destroy}
 * again. The name can be used again at once, for an empty object. In detail:
 * <ul>
 *   <li><b>Handles</b> stay valid, here and on the other members. The next write through any of them creates a
 *       new object. A handle opened with another capacity may then set the new one.</li>
 *   <li><b>Listeners</b> stay registered and follow the new object. An item listener of a queue or a set gets one
 *       removal per element. Entry listeners get nothing, as for {@link LegioMap#clear}. A topic listener learns
 *       with the first message of the new topic that messages are missing.</li>
 *   <li><b>Operations in progress</b> take effect before the destruction, and are then destroyed, or after it, in
 *       the new object. A wait for an element goes on.</li>
 *   <li><b>Locks and semaphores</b> are destroyed only when nobody holds them or waits for them.</li>
 *   <li><b>Latches</b> are never destroyed above zero: their waiters would take it for the end of the count.
 *       At zero nothing is left of them.</li>
 * </ul>
 *
 * <p>Handles are safe for concurrent use. On an HTTP client every operation needs the operator token.
 */
public interface DistributedObjects {
    /** {@link Legio#map(String)}. */
    String MAP = "map";

    /** {@link Legio#replicatedMap(String)}. */
    String REPLICATED_MAP = "replicated-map";

    /** {@link Legio#multiMap(String)}. */
    String MULTIMAP = "multimap";

    /** {@link Legio#ringBuffer(String, int)}. */
    String RING_BUFFER = "ring-buffer";

    /** {@link Legio#list(String)}. */
    String LIST = "list";

    /** {@link Services#queue(String, int)}. */
    String QUEUE = "queue";

    /** {@link Services#topic(String, int)}, with the positions kept for its named readers. */
    String TOPIC = "topic";

    /** {@link Services#crdtSet(String)}. */
    String SET = "set";

    /** {@link Services#counter(String)}. */
    String COUNTER = "counter";

    /** {@link Coordination#tryLock}. A lock exists while it is held. */
    String LOCK = "lock";

    /** {@link Coordination#initSemaphore}. */
    String SEMAPHORE = "semaphore";

    /** {@link Coordination#set(String, long)}. */
    String ATOMIC_LONG = "atomic-long";

    /** {@link Legio#atomicReference(String)}. */
    String ATOMIC_REFERENCE = "atomic-reference";

    /** {@link Legio#countDownLatch(String)}. A latch exists while its count is above zero. */
    String COUNT_DOWN_LATCH = "count-down-latch";

    /** {@link Coordination#map(String, Codec, Codec)}, the maps kept by the CP members. */
    String CP_MAP = "cp-map";

    /**
     * Every object of the cluster, of every type that this cluster offers. The objects kept by the CP members are
     * listed only when the cluster has CP members.
     */
    Inventory list();

    /**
     * Every object of one type.
     *
     * @throws IllegalArgumentException if the cluster does not offer this type
     */
    Inventory list(String type);

    /**
     * The measures of one object, all zero when it does not exist.
     *
     * @throws IllegalArgumentException if the cluster does not offer this type, or if the name is invalid
     * @throws LegioException           if a part of the cluster does not answer
     */
    Statistics statistics(String type, String name);

    default Statistics statistics(Ref object) {
        return statistics(object.type(), object.name());
    }

    /**
     * Destroys the object that has exactly this name. No character of the name is a pattern. Repeating the call is
     * harmless, and answers {@code false} once nothing is left.
     *
     * @return whether the object held something
     * @throws IllegalArgumentException if the cluster does not offer this type, or if the name is invalid or
     *                                  reserved
     * @throws IllegalStateException    if a caller holds the lock or permits of the semaphore, or waits for them,
     *                                  or if the latch is above zero. Nothing changed
     * @throws UnknownOutcomeException  if a part of the cluster did not answer: the object may be destroyed in
     *                                  part. Call again
     * @throws LegioException           if the cluster refuses: nothing changed. For example, a member of an older
     *                                  version is still there, or the cluster is passive
     */
    boolean destroy(String type, String name);

    default boolean destroy(Ref object) {
        return destroy(object.type(), object.name());
    }

    /** An object: its type, one of the constants above, and its name. */
    record Ref(String type, String name) {
        public Ref {
            if (type.isEmpty()) throw new IllegalArgumentException("Expected a type");
            java.util.Objects.requireNonNull(name);
        }
    }

    /**
     * The objects found, ordered by type then by name. An object created or destroyed during the call may be
     * missing.
     *
     * @param complete false when a part of the cluster did not answer: objects may be missing
     */
    record Inventory(boolean complete, List<Ref> objects) {
        public Inventory {
            objects = List.copyOf(objects);
        }
    }

    /**
     * The measures of an object, by name, in two groups that must not be added together. The names depend on the
     * type, and a newer version may add some.
     *
     * @param observer the member that answered
     * @param cluster  measures of the whole object, the same whichever member answers. Empty for the types that
     *                 every member copies ({@link #REPLICATED_MAP}, {@link #SET}, {@link #COUNTER}): the copies
     *                 converge, and nobody compares them
     * @param local    what {@code observer} alone knows: its copy, or what it did since it started. Another member
     *                 gives other values
     */
    record Statistics(Ref object, Observation.Target observer, Map<String, Long> cluster, Map<String, Long> local) {
        public Statistics {
            cluster = java.util.Collections.unmodifiableSortedMap(new TreeMap<>(cluster));
            local = java.util.Collections.unmodifiableSortedMap(new TreeMap<>(local));
        }
    }
}
