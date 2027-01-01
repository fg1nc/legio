package io.fginc.legio;

import io.fginc.legio.api.Consistency;
import io.fginc.legio.api.LegioException;
import io.fginc.legio.internal.node.Node;
import io.fginc.legio.spi.ServiceDirectory;
import java.time.Duration;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import javax.net.ssl.SSLContext;

/**
 * A Legio node running inside this JVM.
 *
 * <pre>{@code
 * try (LegioNode legio = LegioNode.start()) {
 *     LegioMap<String, String> orders = legio.memberMap("orders");
 *     orders.put("A-42", "confirmed");
 * }
 * }</pre>
 *
 * By default the node listens on loopback. To share maps between machines, configure trusted
 * peers and discovery with {@link LegioConfig.Builder}.
 * {@link #shutdown()} hands this node's data over to the others before leaving.
 *
 */
public final class LegioNode implements io.fginc.legio.api.Legio {
    @Override
    public io.fginc.legio.api.Compute compute() {
        return operations().compute(this);
    }

    @Override
    public io.fginc.legio.api.Coordination openSession(java.time.Duration lease) {
        return cp().openSession(lease);
    }

    @Override
    public io.fginc.legio.api.LegioReference<String> atomicReference(String name) {
        return cp().atomicReference(name, io.fginc.legio.api.Codec.TEXT);
    }

    @Override
    public io.fginc.legio.api.LegioCountDownLatch countDownLatch(String name) {
        return cp().countDownLatch(name);
    }

    @Override
    public io.fginc.legio.api.Observation observe() {
        return new MemberServices(this);
    }

    @Override
    public io.fginc.legio.api.Administration admin() {
        return new MemberServices(this);
    }

    @Override
    public io.fginc.legio.api.DistributedObjects objects() {
        return objects;
    }

    /** What each module of this member keeps, by type. */
    private io.fginc.legio.api.DistributedObjects families() {
        var families = new java.util.ArrayList<io.fginc.legio.spi.ObjectFamily>();
        families.add(new MemberObjects.MapFamily(this, node.maps(), node.scheduler()));
        if (structures != null) families.addAll(structures.objects());
        families.addAll(cp.objects());
        return new MemberObjects(families, node.scheduler(), () -> new MemberServices(this).observer());
    }

    /// Samples primary and backup operations for a key without reading the entry. Each responding
    /// member tracks up to eight keys, releasing counters after eight seconds without a sample.
    /// @param map application map, unencrypted, at most 256 characters
    /// @param key key whose serialized form is at most 4096 bytes
    /// @return placement and counters, possibly partial
    public CompletableFuture<KeyActivity> keyActivity(String map, Object key) {
        return node.keyActivity(io.fginc.legio.api.TextEntries.mapName(map), StoredKeys.encode(node.serializer(), key));
    }

    private final Node node;
    private final java.util.List<Object> localViews = new java.util.ArrayList<>();
    private final ConcurrentHashMap<String, LegioMap<?, ?>> maps = new ConcurrentHashMap<>();
    private final AsyncCalls asyncCalls;
    private final CpSubsystem cp;
    private volatile Applications applications;
    private MemberStructures structures;
    private io.fginc.legio.api.DistributedObjects objects;

    private MemberStructures structures() {
        if (structures == null)
            throw new LegioException("Distributed structures require legio-collections on all members");
        return structures;
    }

    private LegioNode(Node node) {
        this.node = node;
        this.asyncCalls = new AsyncCalls(
                task -> node.scheduler().execute("map-async", task),
                node.config().mapTracer());
        this.cp = new CpSubsystem(node);
    }

    private static final class Operations {
        static final Optional<MemberContext.Operations> PROVIDER = java.util.ServiceLoader.load(
                        MemberContext.Operations.class, LegioNode.class.getClassLoader())
                .findFirst();
    }

    private static MemberContext.Operations operations() {
        return Operations.PROVIDER.orElseThrow(() -> new LegioException("Java operations require legio-compute"));
    }

    /// Starts a member using the defaults and `LEGIO_*` environment variables. Use try-with-resources to
    /// leave the cluster when the application is done.
    ///
    /// @return the running member
    /// @see LegioConfig#fromEnvironment()
    public static LegioNode start() {
        return start(LegioConfig.fromEnvironment());
    }

    /// Starts a member with the supplied configuration. If it finds no peers it forms a new cluster.
    /// Starting successfully does not guarantee that all requested backups are available.
    ///
    /// @param config settings built with [LegioConfig#builder()] or read from the environment
    /// @return the running member, which the caller must close
    public static LegioNode start(LegioConfig config) {
        return start(new Node(Objects.requireNonNull(config, "config"), QuerySupport.provider()));
    }

    /** Starts an assembled node; the simulation testkit builds its nodes on simulated machines. */
    static LegioNode start(Node node) {
        return start(node, member -> {});
    }

    /** Installs test observers once all local services exist, before joining or resuming any job. */
    static LegioNode start(Node node, java.util.function.Consumer<LegioNode> beforeJoin) {
        LegioNode legio = new LegioNode(node);
        node.runProcessorsWith(new JavaEntryProcessors(legio::applications, node.serializer(), node.serialFilter()));
        node.runEventPredicatesWith(new JavaEventPredicates(node.serializer(), node.serialFilter()));
        node.runSelectionsWith(new JavaSelections(node.serializer(), node.serialFilter()));
        node.runStoresWith(new JavaMapStores(node.config(), node.serializer()));
        node.installQueryCodec(QuerySupport.codec(node.serialFilter()));
        node.runResolversWith(new JavaConflictResolvers(node.config(), node.serializer()));
        try {
            legio.cp.bind(MemberContext.of(legio));
            legio.structures = java.util.ServiceLoader.load(MemberStructures.class, LegioNode.class.getClassLoader())
                    .findFirst()
                    .orElse(null);
            if (legio.structures != null)
                node.bindReplication(channel -> legio.structures.bind(MemberContext.of(legio), channel));
            legio.objects = legio.families();
            for (var engine : node.engines()) {
                if (engine instanceof MemberContext.Attachment extension)
                    legio.localViews.addAll(extension.attach(legio));
            }
            beforeJoin.accept(legio);
            node.start();
            for (var engine : node.engines()) {
                if (engine instanceof MemberContext.Attachment extension) extension.joined();
            }
        } catch (RuntimeException | Error failure) {
            try {
                if (node.joined()) node.shutdown();
                else node.crash();
            } catch (RuntimeException cleanup) {
                failure.addSuppressed(cleanup);
            }
            throw failure;
        }
        return legio;
    }

    /// The map of the common contract, with this member's local operations. Code that must also run on a
    /// client declares [io.fginc.legio.api.LegioMap] instead of [MemberMap].
    @Override
    public MemberMap<String, String> map(String name) {
        return map(name, (Consistency) null);
    }

    @Override
    public <K, V> MemberMap<K, V> map(
            String name, io.fginc.legio.api.Codec<K> keys, io.fginc.legio.api.Codec<V> values) {
        return map(name, keys, values, null);
    }

    @Override
    public <K, V> MemberMap<K, V> map(
            String name, io.fginc.legio.api.Codec<K> keys, io.fginc.legio.api.Codec<V> values, Consistency level) {
        return new TypedMemberMap<>(
                map(name, level), io.fginc.legio.api.Legio.super.map(name, keys, values, level), keys, values);
    }

    @Override
    public MemberMap<String, String> map(String name, Consistency level) {
        LegioMap<String, String> entries = memberMap(io.fginc.legio.api.TextEntries.mapName(name));
        return new TextMap(level == null ? entries : entries.withConsistency(level));
    }

    /// Opens a partitioned map shared by members of this cluster. Use the same name and compatible key and
    /// value types on each member.
    ///
    /// ```java
    /// LegioMap<String, Long> totals = node.memberMap("totals");
    /// totals.put("Paris", 2L);
    /// long updated = totals.merge("Paris", 1L, Long::sum); // 3
    /// ```
    ///
    /// @param <K> key type, with stable serialized bytes for equal keys
    /// @param <V> value type supported by the configured serializer
    /// @param name cluster-wide map name
    /// @return a handle to the distributed map, created on first use
    /// @throws IllegalArgumentException if the name uses a reserved internal prefix
    @SuppressWarnings("unchecked")
    public <K, V> LegioMap<K, V> memberMap(String name) {
        Objects.requireNonNull(name, "name");
        if (ServiceMaps.reserved(name)) throw new IllegalArgumentException("Reserved map name: " + name);
        return (LegioMap<K, V>) maps.computeIfAbsent(
                name,
                n -> new LegioMap<>(
                        n, node.maps(), node.serializer(), node.serialFilter(), node.trafficMeter(), asyncCalls));
    }

    /// Names of partitioned maps opened here or configured here by exact name, even when empty.
    /// Combine with [ClusterInfo#maps()] to discover maps that only exist on other members.
    ///
    /// @return an immutable set excluding configuration patterns
    public Set<String> localMapNames() {
        var names = new java.util.HashSet<>(maps.keySet());
        node.config().maps().keySet().stream().filter(n -> !n.endsWith("*")).forEach(names::add);
        return Set.copyOf(names);
    }

    /// Compare a bounded list of maps without looking up keys or loading values.
    /// At most one request goes to each remote data member. The local TTL and near-cache
    /// observations remain available even if the cluster counters are unavailable.
    ///
    /// @param names map names to compare, in display order
    /// @return one summary per requested name, in the same order
    /// @throws IllegalArgumentException if more than [MapSummary#LIMIT] names were supplied
    public List<MapSummary> compareMaps(List<String> names) {
        if (names.size() > MapSummary.LIMIT) throw new IllegalArgumentException("Too many maps to compare");
        return node.compareMaps(List.copyOf(names));
    }

    @Override
    public io.fginc.legio.api.LegioEntries<String, String> replicatedMap(String name) {
        return new TextReplica(io.fginc.legio.api.TextEntries.mapName(name), memberReplicatedMap(name));
    }

    /// Small reference data, read entirely from this node.
    ///
    /// @param <K> type of keys shared by readers and writers
    /// @param <V> type of values shared by readers and writers
    /// @param name cluster-wide name of the replicated map
    /// @return a handle that reads from this member's complete local copy
    public <K, V> ReplicatedMap<K, V> memberReplicatedMap(String name) {
        return structures().replicatedMap(name);
    }

    /// Local increments and decrements merge across members, including after a network cut.
    ///
    /// @param name name shared by members contributing to this counter
    /// @return an eventually consistent counter with local reads
    public CrdtCounter counter(String name) {
        return structures().counter(io.fginc.legio.api.TextEntries.mapName(name));
    }

    @Override
    public StringSet crdtSet(String name) {
        Set<String> set = memberSet(io.fginc.legio.api.TextEntries.mapName(name));
        return new StringSet() {
            public boolean add(String value) {
                return set.add(io.fginc.legio.api.TextEntries.value(value));
            }

            public boolean remove(String value) {
                return set.remove(io.fginc.legio.api.TextEntries.value(value));
            }

            @Override
            public boolean contains(String value) {
                return set.contains(io.fginc.legio.api.TextEntries.value(value));
            }

            @Override
            public int size() {
                return set.size();
            }

            public List<String> values() {
                return set.stream().map(String.class::cast).sorted().toList();
            }

            @Override
            public io.fginc.legio.api.Registration addItemListener(
                    io.fginc.legio.api.ItemListener<String> listener, boolean includeValue) {
                return addSetListener(name, new TextItems(listener), includeValue);
            }
        };
    }

    @Override
    public Queue queue(String name, int capacity) {
        var queue = memberQueue(io.fginc.legio.api.TextEntries.mapName(name), capacity, String.class);
        return new Queue() {
            public boolean offer(String value) {
                return queue.offer(io.fginc.legio.api.TextEntries.value(value));
            }

            @Override
            public boolean offer(String value, java.time.Duration wait) throws InterruptedException {
                io.fginc.legio.api.TextEntries.value(value);
                int millis = io.fginc.legio.api.Services.waitMillis(wait);
                if (Thread.interrupted()) throw new InterruptedException();
                return queue.offer(value, millis, java.util.concurrent.TimeUnit.MILLISECONDS);
            }

            public String peek() {
                return queue.peek();
            }

            public int size() {
                return queue.size();
            }

            public String poll(java.time.Duration wait) throws InterruptedException {
                if (Thread.interrupted()) throw new InterruptedException();
                return queue.poll(
                        io.fginc.legio.api.Services.waitMillis(wait), java.util.concurrent.TimeUnit.MILLISECONDS);
            }

            @Override
            public io.fginc.legio.api.Registration addItemListener(
                    io.fginc.legio.api.ItemListener<String> listener, boolean includeValue) {
                return addQueueListener(name, new TextItems(listener), includeValue);
            }
        };
    }

    /** A queue or a set may also hold Java objects: a text view cannot show them. */
    private record TextItems(io.fginc.legio.api.ItemListener<String> text)
            implements io.fginc.legio.api.ItemListener<String> {
        TextItems {
            Objects.requireNonNull(text, "listener");
        }

        @Override
        public void onEvent(io.fginc.legio.api.ItemEvent<String> event) {
            Object value = ((io.fginc.legio.api.ItemEvent<?>) event).value();
            if (value == null || value instanceof String) text.onEvent(event);
            else text.onLost(1);
        }

        @Override
        public void onLost(long count) {
            text.onLost(count);
        }
    }

    @Override
    public Topic topic(String name, int capacity) {
        ReliableTopic<String> topic = memberTopic(io.fginc.legio.api.TextEntries.mapName(name), capacity);
        return new Topic() {
            public long publish(String value) {
                return topic.publish(io.fginc.legio.api.TextEntries.value(value));
            }

            public Feed subscribe(long next) {
                return LocalEvents.subscribe(topic, next, Thread::sleep);
            }

            @Override
            public long publishAll(List<? extends String> values) {
                return topic.publishAll(messages(values));
            }

            @Override
            public CompletableFuture<Long> publishAsync(String value) {
                return topic.publishAsync(io.fginc.legio.api.TextEntries.value(value));
            }

            @Override
            public CompletableFuture<Long> publishAllAsync(List<? extends String> values) {
                return topic.publishAllAsync(messages(values));
            }

            @Override
            public io.fginc.legio.api.Registration addMessageListener(
                    long next, io.fginc.legio.api.TopicListener<String> listener) {
                return topic.addMessageListener(next, new TextListener(listener));
            }

            private static List<? extends String> messages(List<? extends String> values) {
                io.fginc.legio.api.TextEntries.batchSize(values.size());
                values.forEach(io.fginc.legio.api.TextEntries::value);
                return values;
            }
        };
    }

    /** A topic may also hold objects published by {@link #memberTopic}: a text view cannot show them. */
    private record TextListener(io.fginc.legio.api.TopicListener<String> text)
            implements io.fginc.legio.api.TopicListener<String> {
        TextListener {
            Objects.requireNonNull(text, "listener");
        }

        @Override
        public void onMessage(io.fginc.legio.api.TopicMessage<String> message) {
            Object value = ((io.fginc.legio.api.TopicMessage<?>) message).value();
            if (value instanceof String) text.onMessage(message);
            else text.onLost(message.cursor(), 1);
        }

        @Override
        public void onLost(long cursor, long count) {
            text.onLost(cursor, count);
        }

        @Override
        public void onEnd(io.fginc.legio.api.LegioException cause) {
            text.onEnd(cause);
        }
    }

    @Override
    public io.fginc.legio.api.LegioMultiMap<String, String> multiMap(String name) {
        return structures().multiMap(io.fginc.legio.api.TextEntries.mapName(name));
    }

    @Override
    public io.fginc.legio.api.LegioRingBuffer<String> ringBuffer(String name, int capacity) {
        return structures().ringBuffer(io.fginc.legio.api.TextEntries.mapName(name), capacity);
    }

    @Override
    public io.fginc.legio.api.LegioList<String> list(String name) {
        return structures().list(io.fginc.legio.api.TextEntries.mapName(name));
    }

    @Override
    public Feed watch(String name, String key) {
        return LocalEvents.watch(memberMap(io.fginc.legio.api.TextEntries.mapName(name)), key, false);
    }

    @Override
    public <T> Optional<T> service(Class<T> contract) {
        Objects.requireNonNull(contract);
        for (Object view : localViews) if (contract.isInstance(view)) return Optional.of(contract.cast(view));
        return Optional.empty();
    }

    /// An observed-remove set. Concurrent adds survive removal. Use deterministic element encodings.
    ///
    /// @param <E> type of elements exchanged through the structure
    /// @param name name shared by the replicas of this set
    /// @return a set that merges concurrent additions and removals
    public <E> Set<E> memberSet(String name) {
        return structures().set(name);
    }

    /// A FIFO with a fixed capacity shared by all producers and consumers.
    ///
    /// Each change copies the whole queue to the backups. `addAll`, `drainTo` and `clear` do it once for up
    /// to 128 elements, or 1 MiB: prefer them when several elements are ready. When its answer is lost, a
    /// `drainTo` fails with [io.fginc.legio.api.UnknownOutcomeException], and the batch in progress may have
    /// left the queue. The batches before it are in the collection. A smaller maximum limits what can be lost.
    /// An exception of the collection goes to the caller of `drainTo`, and the elements of the batch in progress
    /// that it did not receive are lost. Without a maximum, `drainTo` goes on until it finds the queue empty, and
    /// so does `clear`: while producers keep adding, the call can last.
    ///
    /// @param <E> type of elements exchanged through the structure
    /// @param name queue shared by producers and consumers
    /// @param capacity maximum number of queued elements across the cluster
    /// @return a handle to the shared first-in, first-out queue
    public <E> BlockingQueue<E> memberQueue(String name, int capacity) {
        return structures().queue(name, capacity, null);
    }

    /// A queue handle that checks elements at runtime, even when other handles use different types. An
    /// incompatible head throws [ClassCastException] before it is consumed. This check is local to the
    /// handle and does not change the queue or restrict its other producers.
    ///
    /// @param <E> type of elements exchanged through the structure
    /// @param name queue shared by producers and consumers
    /// @param capacity maximum number of queued elements across the cluster
    /// @param elementType class used to check an element before consuming it
    /// @return a handle to the shared first-in, first-out queue
    public <E> BlockingQueue<E> memberQueue(String name, int capacity, Class<E> elementType) {
        return structures().queue(name, capacity, Objects.requireNonNull(elementType, "elementType"));
    }

    /// An effectively unbounded FIFO for small workloads.
    ///
    /// @param <E> type of elements exchanged through the structure
    /// @param name queue shared by producers and consumers
    /// @return a handle to the shared first-in, first-out queue
    public <E> BlockingQueue<E> memberQueue(String name) {
        return memberQueue(name, Integer.MAX_VALUE);
    }

    /// Calls `listener` for each element that appears in or disappears from this member's copy of a [#memberSet].
    /// The events of a copy come in the order it applied the changes. Adding an element that is already
    /// there, or removing one that a concurrent addition keeps, gives nothing. See
    /// [ReplicatedMap#addEntryListener(EntryListener, boolean)] for the scope and the losses, which are the same.
    ///
    /// @param <E> type of elements exchanged through the structure
    /// @param name name of the set
    /// @param listener callback receiving the elements added and removed
    /// @param includeValue whether the events carry the element
    /// @return a registration to close when notifications are no longer needed
    public <E> io.fginc.legio.api.Registration addSetListener(
            String name, io.fginc.legio.api.ItemListener<E> listener, boolean includeValue) {
        return structures().listenSet(name, listener, includeValue);
    }

    /// Calls `listener` for each element added to or taken from a [#memberQueue], by any member or client, in the
    /// order of the queue. The primary of the queue sends the events, with the order, the queues and the losses of
    /// [LegioMap#addEntryListener(Object, EntryListener, boolean)]. The queue is neither created nor consumed.
    ///
    /// @param <E> type of elements exchanged through the structure
    /// @param name name of the queue, whatever its capacity
    /// @param listener callback receiving the elements added and removed
    /// @param includeValue whether the events carry the element. Without it the element travels but is not decoded
    /// @return a registration to close when notifications are no longer needed
    /// @throws LegioException when a data member did not register the listener within `operationTimeout`
    public <E> io.fginc.legio.api.Registration addQueueListener(
            String name, io.fginc.legio.api.ItemListener<E> listener, boolean includeValue) {
        return structures().listenQueue(name, listener, includeValue);
    }

    /// A bounded replay log with a replicated position per subscriber name.
    ///
    /// @param <E> type of elements exchanged through the structure
    /// @param name shared name of the replay log
    /// @param capacity maximum number of retained messages before older ones are overwritten
    /// @return a bounded topic with named replay positions
    public <E> ReliableTopic<E> memberTopic(String name, int capacity) {
        return structures().topic(name, capacity);
    }

    /// Lexicographically sortable identifier. The high digits encode milliseconds and a logical sequence,
    /// followed by this incarnation's UUID. Strictly increasing here even on clock rollback, approximately
    /// time ordered across members. No network calls.
    ///
    /// @return a new time-ordered identifier
    public String nextId() {
        return HexFormat.of().toHexDigits(node.timestamp()) + "-" + node.self().uuid();
    }

    /// Runs tasks on the members of the cluster: on any member, on a key's owner, on every member, or
    /// map/reduce over a map's partitions. See [ClusterExecutor].
    ///
    /// @return the entry point for submitting tasks to cluster members
    public ClusterExecutor executor() {
        return service(ClusterExecutor.class)
                .orElseThrow(
                        () -> new LegioException(
                                "Service compute is disabled on this member. Enable legio-compute with service(new Capability(\"compute\", 1))"));
    }

    /// Creates an independent Java executor backed by [ClusterExecutor#submit]. Only submit
    /// serializable callables and runnables with serializable captures. Their classes must be
    /// available and allowed on each data member. Incompatible captures are rejected with
    /// [java.util.concurrent.RejectedExecutionException] before dispatch, with no local fallback.
    /// The same retry and result serialization rules as for [Mandatum] apply.
    ///
    /// The futures and lifecycle belong to this adapter in the calling JVM. Cancelling with
    /// interruption or calling [ExecutorService#shutdownNow()] requests remote interruption
    /// on a best-effort basis. Local termination does not confirm that remote code stopped.
    /// Closing an adapter leaves this member and other adapters running.
    ///
    /// @return a fresh adapter to close after use
    public ExecutorService executorService() {
        return executor().asExecutorService();
    }

    /// Named replicated tasks, cron schedules and singleton services.
    ///
    /// @return the cluster's replicated job and service registry
    public ClusterJobs jobs() {
        return service(ClusterJobs.class)
                .orElseThrow(
                        () -> new LegioException(
                                "Service compute is disabled on this member. Enable legio-compute with service(new Capability(\"compute\", 1))"));
    }

    /// Deploy trusted application code and create tasks from it.
    ///
    /// @return the manager of code deployed to the cluster
    public Applications applications() {
        Applications current = applications;
        if (current != null) return current;
        synchronized (this) {
            if (applications == null) applications = operations().applications(this);
            return applications;
        }
    }

    /// Returns this node's identity and advertised address, including the port it actually bound.
    ///
    /// @return this member's identity and actual advertised endpoint
    public Member localMember() {
        return node.self();
    }

    /// Samples one direction of a TCP link. The observer asks the source for existing counters,
    /// without opening a connection from the source to the target.
    ///
    /// @param source UUID of the member initiating requests
    /// @param sourceGeneration expected generation of the source
    /// @param target UUID of the responding member
    /// @param targetGeneration expected generation of the target
    /// @return current connection statistics, or a failed future if unavailable or stale
    public CompletableFuture<TcpLinkStats> tcpLink(
            String source, long sourceGeneration, String target, long targetGeneration) {
        return node.tcpLink(source, sourceGeneration, target, targetGeneration);
    }

    /// Longest time an expired entry may now wait on this member before the background purge frees its
    /// memory: what its last round over the local entries took, or the current one once it has taken
    /// longer. An expired entry is invisible at once in any case. A backup copy that missed the word of
    /// its primary waits one minute more. Local value, no network calls.
    ///
    /// @return about a second per 10,000 entries in the maps where some can expire, up to about 30
    ///     seconds, a minute when the writes renew these maps faster; more past 30 million entries
    public Duration expiryLag() {
        return node.expiryLag();
    }

    /// How long the last comparison of the copies with the backups took on this member, or the current one
    /// once it has taken longer ([LegioConfig.Builder#antiEntropyInterval]). A round only looks for the
    /// entries where two copies differ, and reads a tenth of the partitions whole: it grows with the local
    /// data, not with the writes. Local value, no network calls.
    ///
    /// @return zero before the first round, and while the comparison is turned off
    public Duration antiEntropyRound() {
        return node.antiEntropyRound();
    }

    /// Local TCP activity, or empty when the node uses a different transport. No network calls.
    ///
    /// @return local transport counters, or empty for a non-TCP transport
    public Optional<TcpStats> tcpStats() {
        return node.tcpStats();
    }

    /// The certificates this member presents, their expiry and the outcome of their replacements. Local
    /// values, no file is read.
    ///
    /// @return empty when the member uses no TLS
    public Optional<TlsStatus> tlsStatus() {
        return node.tlsStatus();
    }

    /// Reads the TLS stores of this member again, those of its links and those of [#followTls], without
    /// waiting for [TlsConfig#reloadInterval()]. New connections use the new material as soon as this
    /// returns. The links this member opened to the others are renewed in the background, even when the
    /// files have not changed: a second round over the members, once all have the new files, leaves no link
    /// with a former certificate. A request in progress keeps its link until it is answered.
    ///
    /// On a member of a trust directory ([LegioConfig.Builder#trustedNode]) the certificate of the links
    /// stays: it is the identity its authority approved.
    ///
    /// @throws LegioException when a store is refused ([TlsMaterial#check]) or the member uses no TLS; the
    ///     previous material stays in use
    public void reloadTls() {
        node.reloadTls();
    }

    /// Replaces the TLS stores of the links between members: for an application that receives its
    /// certificates otherwise than by files changed in place, or whose store password changes. `stores` is
    /// also what this member reads afterwards; its reload interval is ignored, the one the member started
    /// with stays.
    ///
    /// @param stores new stores, with the same peer verification
    /// @throws LegioException when the stores are refused, the peer verification differs, the member started
    ///     without TLS or belongs to a trust directory; nothing changes then
    public void reloadTls(TlsConfig stores) {
        node.reloadTls(stores.between());
    }

    /// A TLS context for a server that runs next to this member, such as an HTTPS API, whose new
    /// connections always use the present contents of `stores`. With the very object given to
    /// [LegioConfig.Builder#tls], the context is the one of the links between members. Otherwise the member
    /// reads `stores` now, then follows them until it stops, and counts them in [#tlsStatus()]: call this
    /// once per server. Ask the context for a socket factory or an engine for each connection, or give it
    /// to a server that does, as `com.sun.net.httpserver.HttpsServer`: a factory kept keeps its material.
    ///
    /// @param stores key and trust stores of the server
    /// @return a context to keep as long as this member runs
    /// @throws LegioException when a store cannot be read
    public SSLContext followTls(TlsConfig stores) {
        return node.followTls(stores);
    }

    /// Discovers and calls optional services, even when none are enabled locally.
    public ServiceDirectory serviceDirectory() {
        return node.services();
    }

    /// Publishes a small public fact about this member to the whole cluster, such as the address of
    /// a service it runs next to its data (`legio-server` publishes `http.url`, where its
    /// HTTP API and web console answer). Every member sees it in [MemberInfo#attributes()] of
    /// [#info()] within a few probe periods, and a member that joins later receives it with
    /// the member list. A null value removes the attribute. Not for secrets: attributes travel in
    /// clear and every member, lite ones included, reads them.
    ///
    /// Each change raises this member's incarnation and is gossiped like a membership change, so
    /// keep attributes few and rarely changed: at most 32 of them (31 when this member declares a
    /// [LegioConfig#topology()], which travels as one), keys up to 128 characters, values up to
    /// 1024. Enabled services use one additional reserved attribute, `legio.services`.
    /// Keys `legio.topology` and those starting with `legio.cluster.` are also reserved. They last as
    /// long as this process: a restarted member starts without attributes.
    ///
    /// @param key public attribute name, at most 128 characters
    /// @param value public text of at most 1024 characters, or `null` to remove the attribute
    /// @throws IllegalArgumentException when the key is blank or a limit is exceeded
    public void setMemberAttribute(String key, String value) {
        node.setAttribute(key, value);
    }

    /// The attributes this member publishes, sorted by key.
    ///
    /// @return the attributes published by this member
    public Map<String, String> memberAttributes() {
        return node.attributes();
    }
    /// Local observation. Wait for convergence before maintenance.
    ///
    /// @return the current operating mode as seen by this node
    public ClusterState clusterState() {
        return node.clusterState();
    }
    /// Publish a policy asynchronously. Concurrent changes at the same revision favour the more
    /// restrictive state.
    ///
    /// @param state requested cluster operating mode
    public void setClusterState(ClusterState state) {
        node.setClusterState(state);
    }

    /// Where this member is in the restart of its persistent maps; [PersistenceInfo#NONE] when it keeps
    /// none.
    ///
    /// @return the local recovery phase, awaited members and lost partitions
    public PersistenceInfo persistence() {
        return node.persistence();
    }

    /// Accepts, for the whole cluster, the loss of the partitions of the persistent maps whose copies were
    /// all on members that did not come back after a restart ([PersistenceInfo#lostPartitions()]): they
    /// are served again, empty, and the absent members leave the cluster's baseline. Irreversible; a
    /// member that comes back later keeps its copies only if the cluster has not run without it longer
    /// than `tombstoneTtl`.
    ///
    /// @throws IllegalStateException when this member keeps no persistent map, or no partition is lost
    public void acceptDataLoss() {
        node.acceptDataLoss();
    }

    /// Backs the persistent maps of the whole cluster up into `dir`, on this member's file
    /// system: a consistent copy, holding every write acknowledged before the backup started.
    ///
    /// The cluster is [ClusterState#PASSIVE] meanwhile: writes are refused until the backup
    /// is written, then the cluster goes back to its previous state. Copying runs at about the speed
    /// of a migration of every partition to this member.
    ///
    /// @param dir a new or empty directory
    /// @return metadata for the completed backup
    /// @throws IllegalStateException when no map is persistent, the directory holds files, the
    ///     persistent maps are restarting or have lost partitions, or another backup or restore runs
    ///     on this member
    /// @throws LegioException        when a copy cannot be pulled or a file written
    public BackupInfo backupMaps(java.nio.file.Path dir) {
        return node.backupMaps(Objects.requireNonNull(dir, "dir"));
    }

    /// [#backupMaps(java.nio.file.Path)] into `name` under [LegioConfig#backupDir()].
    ///
    /// @param name letters, digits, `.`, `_` and `-`, starting with a letter or a digit
    /// @return metadata for the completed backup
    /// @throws IllegalArgumentException when the name is not one
    /// @throws IllegalStateException    when no backup directory is configured, or as
    ///     [#backupMaps(java.nio.file.Path)]
    public BackupInfo backupMaps(String name) {
        return backupMaps(backupPath(name));
    }

    /// Restores the backup in `dir` (from [#backupMaps]) into the persistent maps of the
    /// cluster. Each entry is merged into every copy of its partition as a migration merges it:
    /// it replaces the copy's own only when it is newer. Into a cluster whose maps are empty, the
    /// maps become what the backup holds; in a running cluster, an entry written since the backup
    /// keeps its newer value. An entry removed since (or cleared) keeps its removal as long as its
    /// removal marker is kept, `tombstoneTtl`; past that, the backup's version comes back.
    ///
    /// Every partition file is checked before the first merge. Keep the directory unchanged
    /// throughout the restore. The files are read again to apply their entries. A failure during
    /// this second phase can leave changes visible, including on replicas still awaiting confirmation.
    ///
    /// @param dir directory containing the backup to read
    /// @return metadata of the restored backup
    /// @throws IllegalStateException when the directory holds no finished backup, the backup comes
    ///     from a cluster with another partition count, a map in the backup is not persistent here,
    ///     the persistent maps are restarting or have lost partitions, or another backup or restore
    ///     runs on this member
    /// @throws LegioException        when a file fails its checks or a copy does not take its entries;
    ///     restoring again is safe
    public BackupInfo restoreMaps(java.nio.file.Path dir) {
        return restoreMaps(dir, RestoreMode.REQUIRE_PERSISTENCE);
    }

    /// As [#restoreMaps(java.nio.file.Path)], with an explicit choice of how to handle volatile maps.
    /// [RestoreMode#ALLOW_VOLATILE_MAPS] leaves them in memory only.
    ///
    /// @param dir directory containing the backup to read
    /// @param mode policy for maps that are not configured as persistent
    /// @return metadata of the restored backup
    public BackupInfo restoreMaps(java.nio.file.Path dir, RestoreMode mode) {
        return node.restoreMaps(Objects.requireNonNull(dir, "dir"), Objects.requireNonNull(mode, "mode"));
    }

    /// [#restoreMaps(java.nio.file.Path)] from `name` under [LegioConfig#backupDir()].
    ///
    /// @param name backup name relative to the configured backup directory
    /// @return metadata of the restored backup
    public BackupInfo restoreMaps(String name) {
        return restoreMaps(backupPath(name));
    }

    /// [#restoreMaps(java.nio.file.Path, RestoreMode)] from `name` under [LegioConfig#backupDir()].
    ///
    /// @param name backup name relative to the configured backup directory
    /// @param mode policy for maps that are not configured as persistent
    /// @return metadata of the restored backup
    public BackupInfo restoreMaps(String name, RestoreMode mode) {
        return restoreMaps(backupPath(name), mode);
    }

    private java.nio.file.Path backupPath(String name) {
        Objects.requireNonNull(name, "name");
        if (!name.matches("[A-Za-z0-9][A-Za-z0-9._-]{0,127}")) {
            throw new IllegalArgumentException(
                    "Backup name must be letters, digits, '.', '_' or '-', starting with a letter or a digit: " + name);
        }
        java.nio.file.Path root = node.config().backupDir();
        if (root == null) {
            throw new IllegalStateException("No backup directory is configured (LEGIO_BACKUP_DIR)");
        }
        return root.resolve(name);
    }

    /// Members this node counts (alive or suspected), sorted by address.
    ///
    /// @return alive and suspected members in address order
    public List<Member> members() {
        return node.members();
    }

    /// Sends one direct membership ping from this node to a remote member in [#members()]. Uses the
    /// configured transport and [LegioConfig#probeTimeout()], without a helper or retry. Success means
    /// this request received the target's acknowledgement. It does not test a connection initiated in the
    /// other direction or change the local failure detector.
    ///
    /// @param target remote member whose direct connection to this node should be tested
    /// @return a future completed exceptionally if the target is not a current remote member,
    ///         this node is not joined, or the target does not acknowledge the ping in time
    public CompletableFuture<Void> probe(Member target) {
        return node.probe(Objects.requireNonNull(target));
    }

    /// Requests the JVM counters of a single live member through the configured cluster transport.
    /// The target member needs the optional legio-metrics provider.
    /// A member samples at most once per second. A remote request times out after one second.
    ///
    /// @param uuid target member identifier from [Member#uuid()]
    /// @param generation expected generation from [MemberInfo#generation()]
    /// @return the observation, or a failed future if the member is absent, unavailable or restarted
    public CompletableFuture<JvmInfo> jvmInfo(String uuid, long generation) {
        return node.jvmInfo(Objects.requireNonNull(uuid), generation);
    }

    /// Current members and their process generations, including suspected and lite members.
    /// This local snapshot requests neither storage statistics nor a partition scan.
    ///
    /// @return member identifiers mapped to their generation, ordered by identifier
    public Map<String, Long> memberGenerations() {
        return node.memberGenerations();
    }

    /// Samples map traffic initiated by a specific process, including a lite member.
    ///
    /// @param uuid member identity from the local membership view
    /// @param generation expected generation from [MemberInfo#generation()]
    /// @return the member's rolling distribution, failing on an unavailable or replaced member
    public CompletableFuture<MapTraffic> mapTraffic(String uuid, long generation) {
        return node.mapTraffic(Objects.requireNonNull(uuid), generation);
    }

    /// The cluster as this node sees it, at once and without network: members, partition table,
    /// redundancy, and the storage of this node only (the other members' is unknown). Print it for a
    /// readable table. Counting this node's storage reads its entries, as `size()` does.
    ///
    /// @return a snapshot based on this member's local knowledge
    public ClusterInfo info() {
        return node.info();
    }

    /// The cluster with the storage of every member: asks each data member for what it stores and the
    /// copies it still waits for. A member that does not answer within `callTimeout` is reported with an
    /// unknown storage and its copies count as missing; the future never fails because of it.
    ///
    /// @return a future containing the collected report, with missing responses marked unknown
    public CompletableFuture<ClusterInfo> clusterInfo() {
        return node.clusterInfo();
    }

    /// The ASCII banner of this node: logo, motto, version, cluster, member and role, as logged at start.
    /// Without legio-reports, returns the single startup log line.
    ///
    /// @param color whether to add ANSI colors (only for a terminal)
    /// @return the formatted startup summary for this node
    public String banner(boolean color) {
        return node.banner(color);
    }

    /// True once this node is part of a cluster and serves operations.
    ///
    /// @return `true` once this member can serve operations
    public boolean isReady() {
        return node.isRunning() && node.joined();
    }

    /// {@return whether local admission is closed, including during maintenance preflight}
    public boolean inMaintenance() {
        return node.maintenance().excluded();
    }

    /// Returns this member's current maintenance observation. Only a fresh guarded shutdown
    /// revalidates the other members and commits a stop.
    ///
    /// @return the most recent local observation
    public MaintenanceStatus maintenanceStatus() {
        return node.maintenance().status();
    }

    /// Checks the prospective placement and destination budgets without entering maintenance.
    /// The estimate may change while clients continue to write or the topology changes.
    ///
    /// @param uuid expected local identity
    /// @param generation expected process generation from [#info()]
    /// @return estimated movements and the first reason for refusal, if any
    /// @throws LegioException if the member is unavailable or its identity does not match
    public MaintenancePreview previewMaintenance(String uuid, long generation) {
        return node.maintenance().preview(uuid, generation);
    }

    /// Closes local admission as soon as the target identity is validated, then checks
    /// every participant before changing placement. A failed preflight reopens admission.
    ///
    /// @param uuid expected local identity
    /// @param generation expected process generation from [#info()]
    /// @return the initial progress or the status of an existing operation
    /// @throws LegioException if the member or the cluster cannot be drained
    public MaintenanceStatus startMaintenance(String uuid, long generation) {
        return node.maintenance().start(uuid, generation);
    }

    /// Cancels a drain or returns a restarted member to normal placement.
    ///
    /// @param uuid expected local identity
    /// @param generation expected process generation
    public void resumeMember(String uuid, long generation) {
        node.maintenance().resume(uuid, generation);
    }

    /// Checks live confirmations again and closes this member only after a successful drain.
    ///
    /// @param uuid expected local identity
    /// @param generation expected process generation
    /// @throws LegioException if any confirmation is unavailable
    public void shutdownAfterMaintenance(String uuid, long generation) {
        node.maintenance().stop(uuid, generation, this::shutdown);
    }

    /// Hands this node's partitions over to the other members, then leaves.
    public void shutdown() {
        cp.close();
        node.shutdown();
    }

    /// Shuts down this member via [#shutdown()]. Use try-with-resources to close it even if a job fails.
    @Override
    public void close() {
        shutdown();
    }

    Node node() {
        return node;
    }

    /// Current local index definitions, including the ones configured at startup.
    ///
    /// @param map name of the map whose indexes are being accessed
    /// @return index definitions grouped by attribute path
    public Map<String, MapConfig.IndexType> indexes(String map) {
        return Map.copyOf(node.indexes(map));
    }
    /// Change a secondary index on the current data members and this member. A null type drops it. Changes
    /// are transient. Repeat after a join or a partial failure. A missing index costs a scan.
    ///
    /// @param map name of the map whose indexes are being accessed
    /// @param path attribute path to index or remove
    /// @param type index to create, or `null` to drop the index
    public void changeIndex(String map, String path, MapConfig.IndexType type) {
        if (map.isBlank() || map.startsWith(LegioConfig.RESERVED_MAP_PREFIX))
            throw new IllegalArgumentException("Invalid map");
        QuerySupport.require().validate(path);
        executor().changeIndex(map, path, type);
    }

    // --- CP subsystem ---

    /// Strongly consistent structures kept by Raft among the CP members: locks with fencing tokens, atomic
    /// counters, semaphores, maps with multi-key transactions. Off unless the cluster has CP members; see
    /// [CpSubsystem].
    ///
    /// @return the entry point for consensus-backed maps and synchronization primitives
    public CpSubsystem cp() {
        return cp;
    }
}
