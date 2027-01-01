package io.fginc.legio.internal.data;

import io.fginc.legio.LegioConfig;
import io.fginc.legio.Member;
import io.fginc.legio.api.LegioException;
import io.fginc.legio.internal.cluster.ClusterView;
import io.fginc.legio.internal.cluster.Membership;
import io.fginc.legio.internal.cluster.MembershipListener;
import io.fginc.legio.internal.data.EventMessages.Events;
import io.fginc.legio.internal.data.EventMessages.EventsAck;
import io.fginc.legio.internal.data.EventMessages.Item;
import io.fginc.legio.internal.data.EventMessages.Origin;
import io.fginc.legio.internal.data.EventMessages.Renew;
import io.fginc.legio.internal.data.EventMessages.Subscribe;
import io.fginc.legio.internal.data.EventMessages.SubscribeRefused;
import io.fginc.legio.internal.data.EventMessages.Unknown;
import io.fginc.legio.internal.data.EventMessages.Unsubscribe;
import io.fginc.legio.internal.data.Maps.Event;
import io.fginc.legio.internal.data.Maps.EventSink;
import io.fginc.legio.internal.data.Maps.EventType;
import io.fginc.legio.internal.data.Maps.Subscription;
import io.fginc.legio.internal.net.Ack;
import io.fginc.legio.internal.net.Failure;
import io.fginc.legio.internal.net.Messenger;
import io.fginc.legio.internal.partition.EventMark;
import io.fginc.legio.internal.partition.EventPosition;
import io.fginc.legio.internal.partition.Handover;
import io.fginc.legio.internal.partition.PartitionService;
import io.fginc.legio.internal.time.Scheduler;
import io.fginc.legio.spi.BoundedInput;
import io.fginc.legio.spi.Clock;
import io.fginc.legio.spi.Message;
import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.atomic.LongAdder;
import java.util.function.Consumer;
import java.util.function.Supplier;

/**
 * Map events, on both ends.
 *
 * <p><b>Primary.</b> Every write, expiry and eviction a primary makes gets a place in its
 * partition's stream for the map ({@link PartitionService#nextEvent}): the epoch the primary
 * claimed and a sequence number, carried to the backups with the write. Each subscription has an
 * outbound queue here; a sender drains it in batches ({@link Events}), one batch in flight, sent
 * again until the subscriber acknowledges it: at least once, in order. A queue over
 * {@value #QUEUE_LIMIT} items or {@value #QUEUE_BYTES} bytes of keys and values drops its oldest,
 * and sends ahead of the rest a {@link Item#MARK} at the latest place dropped for each partition:
 * the subscriber reports the loss even when the partition stays quiet. A subscriber whose listener
 * is {@value #QUEUE_LIMIT} calls or {@value #QUEUE_BYTES} bytes behind does not acknowledge: the
 * queue keeps the events, and drops them past its limits.
 *
 * <p><b>Subscriber.</b> Keeps, for each partition, the last place it has seen. In the same epoch it
 * expects the next number: a duplicate is dropped, a hole is reported as lost events. A new epoch
 * starts at 1 and carries the latest place of earlier epochs its primary knew when it took the
 * partition ({@link EventPosition#prior}, from its own copy and the copies it pulled): if the
 * subscriber has seen that far, nothing was lost; else it holds the new epoch's events for a call
 * timeout, for the old primary's last events to arrive, then reports the loss. Nothing is lost
 * silently, except an event a primary gave out and never sent nor replicated before crashing,
 * whose write is lost with it.
 *
 * <p>When every copy of a partition is lost, or on the side of a network split that has none, the next
 * primary starts from an earlier place: a lower epoch, or the same one with lower numbers. {@link Events}
 * says which process numbers its items ({@link Origin}), so that such a primary is told from a late item:
 * the stream goes back to its place, and events are reported lost.
 *
 * <p><b>Registration.</b> A subscription is sent to every data member. Every second the subscriber names
 * all of its subscriptions to each of them, in one message ({@link #refresh}), and sends again those
 * the member answers it does not know: a member that joins, restarts or dropped the subscription (it
 * thought the subscriber gone) registers it again. Registering takes each partition's lock in turn and queues a
 * {@link Item#MARK} with the stream's place, so that the subscriber can tell the events it missed.
 * A partition that changes primary during the registration starts at its first event received.
 * A member that hands a partition over passes its subscriptions along ({@link Handover}): a member
 * that just joined has them before it serves, without waiting for the next refresh.
 *
 * <p><b>Resets.</b> A primary that claims a partition, or merges entries from another copy into the
 * one it serves, sends {@link Item#RESET}, outside the numbering; {@code clear} gives each served
 * partition a numbered {@link Item#CLEARED}. The
 * subscriber calls {@link EventSink#reset} for both, when its stream starts, and when it enters a
 * new epoch: what it learned of the partition before may be wrong (a near cache drops the
 * partition, a plain listener ignores it). It then reads a {@code RESET} as a {@code MARK} at its
 * place: the claim of a new epoch carries the last place of the earlier ones, so a change the
 * subscriber missed there is reported lost.
 *
 * <p><b>Filtered</b> subscriptions ({@link Maps.EventFilter}) are filtered by the primary, before
 * the queue. Each has a stream of its own in each partition, numbered like the map's in the epochs
 * of the primaries but counting only the changes selected ({@link Place}): what the filter leaves out
 * makes no hole, and a hole counts the selected events lost. The places given out go to the backups
 * with the write ({@link EventStamp}) and with a copy of the partition ({@link Handover}). A change
 * the filter cannot be tested on takes a place as a {@link Item#MARK}: the subscriber reports one
 * event lost. A primary that registers a subscription opens its stream at the place of the map's,
 * never behind the subscription's own ({@link Item#START}); when the subscriber already counted on
 * its events, or when a new primary does not know how far the subscription's stream went, some may
 * have been missed, and the item says so ({@link Item#GAP}).
 *
 * <p><b>Followed</b> maps ({@link Maps#follow}) are filtered subscriptions whose subscriber keeps the
 * entries. It gets what each selected entry is after a change ({@link Subscribe#follows}), and asks the
 * primary to state the entries of a partition ({@link #state}): a stated entry goes through the same queue
 * as the changes, under the partition lock, so that what comes last is always what is true. It takes no
 * place in the stream, whose numbering is that of the changes alone. Read twice after a lost
 * acknowledgement, it is dropped once the stream went past it. Dropped from a full queue, it leaves a
 * {@link Item#RESET}. See {@link MapFollows} for the subscriber.
 *
 * <p><b>Local</b> subscriptions get the events of the partitions this member is primary for, in
 * the publishing order, without network nor numbering. {@link EventSink#reset} tells them that the entries
 * of such a partition changed without events: this member took it, merged entries from another copy into it,
 * or cleared it.
 */
public final class MapEvents implements MembershipListener, Handover {

    private static final System.Logger LOG = System.getLogger(MapEvents.class.getName());

    /** Items an outbound queue keeps for a slow or unreachable subscriber; older ones are dropped. */
    static final int QUEUE_LIMIT = 10_000;

    /**
     * Bytes of keys and values (about, see {@link #bytes}) an outbound queue, or a listener's
     * calls still to run, keeps at most; older items are dropped, as past {@link #QUEUE_LIMIT}. The
     * newest item always stays, whatever its size.
     */
    static final long QUEUE_BYTES = 64L << 20;

    /**
     * Most items per {@link Events} message; it also stops at {@link Messenger#PIECE_BYTES} of keys
     * and values, past its first item.
     */
    static final int BATCH = 256;

    /** Least time between two logs of a failing predicate, per subscription. */
    private static final long FAILURE_LOG_INTERVAL_MILLIS = 60_000;

    /** Delay before sending a batch again after a failure. */
    static final Duration RETRY = Duration.ofMillis(200);

    private final LegioConfig config;
    private final Clock clock;
    private final Scheduler scheduler;
    private final Membership membership;
    private final PartitionService partitions;
    private final Messenger messenger;
    private final Supplier<String> ids;
    /** Tells the events of this process from those of an earlier one of the same member. */
    private final String process;

    /** Map-wide subscriptions of this member, by id. */
    private final ConcurrentHashMap<String, Listener> listeners = new ConcurrentHashMap<>();
    /** Local subscriptions of this member, by map. */
    private final ConcurrentHashMap<String, CopyOnWriteArrayList<Listener>> locals = new ConcurrentHashMap<>();
    /** Subscriptions this member sends events to, as a primary, by map. */
    private final ConcurrentHashMap<String, Outbounds> outbound = new ConcurrentHashMap<>();

    /** The subscriptions of {@link #outbound}, by id. */
    private final ConcurrentHashMap<String, Outbound> byId = new ConcurrentHashMap<>();

    /** Runs the predicates of the filters; {@code null} refuses them. */
    private volatile Maps.EventPredicates predicates;

    private volatile boolean running = true;

    /** @param ids new subscription ids (seeded in a simulation) */
    public MapEvents(
            LegioConfig config,
            Clock clock,
            Scheduler scheduler,
            Membership membership,
            PartitionService partitions,
            Messenger messenger,
            Supplier<String> ids) {
        this.config = config;
        this.clock = clock;
        this.scheduler = scheduler;
        this.membership = membership;
        this.partitions = partitions;
        this.messenger = messenger;
        this.ids = ids;
        this.process = ids.get();
    }

    public void registerHandlers() {
        messenger.register(EventsAck.TYPE);
        messenger.register(SubscribeRefused.TYPE);
        messenger.register(Unknown.TYPE);
        messenger.register(Subscribe.TYPE, this::handleSubscribe);
        messenger.register(Renew.TYPE, this::handleRenew);
        messenger.register(Unsubscribe.TYPE, this::handleUnsubscribe);
        messenger.register(Events.TYPE, this::handleEvents);
    }

    void runPredicatesWith(Maps.EventPredicates runtime) {
        predicates = runtime;
    }

    public void stop() {
        running = false;
        for (Listener listener : listeners.values()) {
            listener.stopped();
        }
    }

    /**
     * Graceful stop, once the others know this member left: waits, up to the timeout,
     * until the events it queued as primary reached their subscribers. Without it they would be
     * reported lost to the subscribers by the next primaries.
     */
    public void drain(Duration timeout) {
        long deadline = clock.nanos() + timeout.toNanos();
        while (running && pending() && clock.nanos() < deadline) {
            sleep(Duration.ofMillis(10));
        }
    }

    private boolean pending() {
        for (Outbounds map : outbound.values()) {
            for (Outbound out : map.all) {
                synchronized (out) {
                    if (!out.closed && (!out.queue.isEmpty() || out.dropped > 0)) {
                        return true;
                    }
                }
            }
        }
        return false;
    }

    // --- primary side -------------------------------------------------------------------------

    /**
     * Gives out the event of a change and queues it for the map's subscriptions. Called by the
     * primary under the partition lock, for every change, listened or not: the numbering is what
     * tells a later subscriber what it missed.
     *
     * @param delivered counts the subscriptions that get the event
     * @return the places given out, for the backups
     */
    EventStamp publish(
            LongAdder delivered, int p, String map, EventType type, byte[] key, byte[] oldValue, byte[] newValue) {
        EventPosition position = partitions.nextEvent(p, map);
        Outbounds remote = outbound.get(map);
        CopyOnWriteArrayList<Listener> local = locals.get(map);
        List<EventStamp.Place> places = List.of();
        int reached = 0;
        if (remote != null) {
            places = new ArrayList<>(0);
            Change change = new Change(predicates, type, key, oldValue, newValue);
            reached = publish(remote.ofMap, p, position, change, places)
                    + publish(remote.of(key), p, position, change, places);
        }
        if (local != null) {
            reached += local.size();
            for (Listener l : local) {
                l.deliverLocal(
                        p, new Event(type, key, l.includeValues ? oldValue : null, l.includeValues ? newValue : null));
            }
        }
        if (reached > 0) {
            delivered.add(reached);
        }
        return new EventStamp(position.mark(), places);
    }

    /** Queues a change for those of {@code subscriptions} that want it, and adds their places; how many get it. */
    private static int publish(
            List<Outbound> subscriptions, int p, EventPosition position, Change change, List<EventStamp.Place> places) {
        int reached = 0;
        Item item = null;
        for (Outbound out : subscriptions) {
            if (out.filter == null) {
                if (item == null) item = change.at(p, position);
                out.offer(p, item);
                reached++;
                continue;
            }
            if (!out.open[p]) {
                continue;
            }
            Item selected = out.select(p, position.mark().epoch(), change);
            if (selected != null) {
                out.offer(p, selected);
                reached++;
                places.add(new EventStamp.Place(out.id, selected.mark()));
            }
        }
        return reached;
    }

    /** Whether a change of the entry made here may reach a listener. */
    boolean listened(String map, byte[] key) {
        Outbounds remote = outbound.get(map);
        CopyOnWriteArrayList<Listener> local = locals.get(map);
        return remote != null && (!remote.ofMap.isEmpty() || !remote.of(key).isEmpty())
                || local != null && !local.isEmpty();
    }

    /**
     * Records the places a primary gave out for a change, on a backup: once primary, this member
     * tells the subscribers how far their streams went. Caller holds the partition lock.
     */
    void note(int p, EventStamp stamp) {
        for (EventStamp.Place place : stamp.filtered()) {
            Outbound out = byId.get(place.subscription());
            if (out != null) {
                out.place(p).note(place.mark());
            }
        }
    }

    /**
     * How far the streams of the map went in the partition, for a backup that missed some writes.
     * Caller holds the partition lock of a partition this member serves.
     */
    EventStamp latest(int p, String map) {
        Outbounds remote = outbound.get(map);
        List<EventStamp.Place> places = new ArrayList<>();
        if (remote != null) {
            for (Outbound out : remote.all) {
                if (out.filter != null && out.open[p]) {
                    places.add(new EventStamp.Place(out.id, out.place(p).known));
                }
            }
        }
        return new EventStamp(partitions.knownEvent(p, map), places);
    }

    /**
     * Gives out a place in the partition's stream for the clearing of the map, and queues it for
     * the map-wide subscriptions ({@link Item#CLEARED}): their subscribers forget what they knew
     * of the partition. Called by the primary under the partition lock. No event is published.
     *
     * @return the mark given out
     */
    EventMark cleared(int p, String map) {
        EventPosition position = partitions.nextEvent(p, map);
        Outbounds remote = outbound.get(map);
        if (remote != null) {
            for (Outbound out : remote.all) {
                if (out.filter != null && !out.open[p]) {
                    continue;
                }
                EventPosition at = out.filter == null
                        ? position
                        : out.place(p).next(position.mark().epoch());
                out.offer(p, new Item(p, at.mark(), at.prior(), Item.CLEARED, null, null, null));
            }
        }
        resetLocals(locals.get(map), p);
        return position.mark();
    }

    private void resetLocals(List<Listener> ofMap, int p) {
        if (ofMap == null) return;
        for (Listener local : ofMap) {
            local.reset(p, partitions.epoch(p));
        }
    }

    /**
     * Gives out a place in the partition's stream for an entry that now expires sooner, and queues it for
     * the map-wide subscriptions without filter ({@link Item#SOONER}). Called by the primary under the
     * partition lock. Filtered subscriptions and local listeners get nothing: the value did not change, so
     * their own streams give out no place.
     *
     * <p>The backups do not get the place: nobody misses an event when this member crashes before it sends the
     * item, and the next primary resets what the subscribers know of the partition.
     */
    void sooner(int p, String map, byte[] key) {
        EventPosition position = partitions.nextHint(p, map);
        Outbounds remote = outbound.get(map);
        if (remote != null) {
            Item item = null;
            for (Outbound out : remote.ofMap) {
                if (out.filter != null) {
                    continue;
                }
                if (item == null) {
                    item = new Item(p, position.mark(), position.prior(), Item.SOONER, key, null, null);
                }
                out.offer(p, item);
            }
        }
    }

    /**
     * Tells the followers of the map that an entry came from its store: such a load is no change, and makes
     * no event. Called by the primary under the partition lock.
     */
    void fetched(int p, String map, byte[] key, byte[] value) {
        Outbounds remote = outbound.get(map);
        if (remote == null) {
            return;
        }
        for (Outbound out : remote.ofMap) {
            if (out.follows && out.open[p]) {
                out.state(p, partitions.lastEvent(p, map).mark().epoch(), key, value);
            }
        }
    }

    /**
     * Whether this member queues the changes of partition {@code p} for the followed map {@code id}, and
     * its queue has room for a load. Caller holds the partition lock.
     */
    boolean loads(String id, int p) {
        Outbound out = byId.get(id);
        if (out == null || !out.follows || !out.open[p]) {
            return false;
        }
        synchronized (out) {
            return !out.closed && out.queue.size() < QUEUE_LIMIT / 2 && out.queuedBytes < QUEUE_BYTES / 2;
        }
    }

    /**
     * States those of {@code entries} that match to the followed map {@code id}. Caller holds the lock of
     * the partition, which this member serves, and read the entries under it.
     *
     * @return how many were stated
     */
    int state(String id, int p, List<Maps.KeyValue> entries) {
        Outbound out = byId.get(id);
        if (out == null) {
            return 0;
        }
        long epoch = partitions.lastEvent(p, out.map).mark().epoch();
        int stated = 0;
        for (Maps.KeyValue entry : entries) {
            if (out.state(p, epoch, entry.key(), entry.value())) stated++;
        }
        return stated;
    }

    /** Ends the answer to a load, see {@link Item#LOADED}. Caller holds the lock of the partition. */
    void loaded(String id, int p, byte[] last, long request) {
        Outbound out = byId.get(id);
        if (out != null) {
            long epoch = partitions.lastEvent(p, out.map).mark().epoch();
            out.offer(p, Item.loaded(p, out.place(p).at(epoch), last, request));
        }
    }

    /** Listeners of the map registered in this JVM, map-wide and local. */
    int listeners(String map) {
        CopyOnWriteArrayList<Listener> local = locals.get(map);
        int count = local == null ? 0 : local.size();
        for (Listener l : listeners.values()) {
            if (l.map.equals(map)) {
                count++;
            }
        }
        return count;
    }

    private Message handleSubscribe(Subscribe s) {
        return register(s, s.established());
    }

    private Message handleRenew(Renew renew) {
        List<String> unknown = new ArrayList<>();
        for (Renew.Renewal r : renew.subscriptions()) {
            if (!known(r.id(), r.established())) unknown.add(r.id());
        }
        return new Unknown(unknown);
    }

    /** Whether this member has the subscription, which its subscriber may now count on. */
    private boolean known(String id, boolean established) {
        Outbound out = byId.get(id);
        if (out != null && established) out.established = true;
        return out != null;
    }

    /**
     * Registers a subscription this member does not have yet.
     *
     * @param accepted the subscriber already counts on this subscription: a filter that cannot be read
     *                 here is not refused, each change is reported lost instead
     */
    private Message register(Subscribe s, boolean accepted) {
        if (known(s.id(), s.established())) return new Ack();
        Outbounds map = outbound.computeIfAbsent(s.map(), m -> new Outbounds());
        Outbound out;
        synchronized (map.registering) {
            if (known(s.id(), s.established())) return new Ack();
            Maps.EventPredicate predicate = null;
            if (s.filter() instanceof Maps.EventFilter.Matching matching) {
                try {
                    predicate = predicate(matching);
                } catch (Exception | LinkageError | StackOverflowError e) {
                    String reason = "Member " + membership.self() + " cannot run the predicate of a listener of map '"
                            + s.map() + "': " + e;
                    if (!accepted) {
                        return new SubscribeRefused(reason);
                    }
                    LOG.log(
                            System.Logger.Level.WARNING,
                            () -> reason + "; each change it makes to the map is reported lost to the listener",
                            e);
                    predicate = (key, value) -> {
                        throw new LegioException(reason);
                    };
                }
            }
            out = new Outbound(s, predicate, partitions.partitionCount());
            synchronized (map) {
                map.add(out);
                byId.put(out.id, out);
            }
        }
        // Opened partition by partition under its lock: from its mark on, every event of the
        // partition reaches the queue.
        for (int p = 0; p < partitions.partitionCount(); p++) {
            int partition = p;
            partitions.withLock(p, () -> {
                if (out.filter != null) {
                    openFiltered(out, partition);
                    return;
                }
                out.open(partition);
                if (partitions.serves(partition)) {
                    EventPosition at = partitions.lastEvent(partition, s.map());
                    out.offer(partition, new Item(partition, at.mark(), at.prior(), Item.MARK, null, null, null));
                }
            });
        }
        return new Ack();
    }

    private Maps.EventPredicate predicate(Maps.EventFilter.Matching matching) throws Exception {
        Maps.EventPredicates runtime = predicates;
        if (runtime == null) {
            throw new LegioException("no predicate runs here");
        }
        return runtime.prepare(matching.predicate());
    }

    /** Opens a partition of a filtered subscription; caller holds the partition lock. */
    private void openFiltered(Outbound out, int p) {
        if (out.filter instanceof Maps.EventFilter.Key one && partitions.partitionOf(one.key()) != p) {
            return;
        }
        out.open(p);
        Place place = out.place(p);
        if (!partitions.serves(p)) {
            // a new subscription misses nothing here; an earlier one waits for the primary's places
            place.certain |= !out.established;
            return;
        }
        EventPosition at = partitions.lastEvent(p, out.map);
        place.start(at);
        out.offer(p, start(p, at, out.established && happened(at)));
    }

    private static boolean happened(EventPosition at) {
        return at.mark().seq() > 0 || at.prior().seq() > 0;
    }

    private static Item start(int p, EventPosition at, boolean gap) {
        return new Item(p, at.mark(), at.prior(), gap ? Item.GAP : Item.START, null, null, null);
    }

    /** The subscriptions this member queues events for, passed with each copy it gives. */
    @Override
    public List<Handover.Payload> export(int partition) {
        List<Handover.Payload> items = new ArrayList<>();
        for (Outbounds map : outbound.values()) {
            for (Outbound o : map.all) {
                synchronized (o) {
                    if (o.closed) {
                        continue;
                    }
                }
                if (o.filter != null && !o.open[partition]) {
                    continue; // of a key of another partition, or still registering: the subscriber sends it too
                }
                ByteArrayOutputStream bytes = new ByteArrayOutputStream();
                try (DataOutputStream out = new DataOutputStream(bytes)) {
                    new Subscribe(
                                    o.id,
                                    o.map,
                                    o.includeValues,
                                    o.subscriber,
                                    o.resets,
                                    o.filter,
                                    o.established,
                                    o.follows)
                            .write(out);
                    if (o.filter != null) {
                        Place place = o.place(partition);
                        EventMark known = partitions.withLock(partition, () -> place.certain ? place.known : null);
                        out.writeBoolean(known != null);
                        if (known != null) known.write(out);
                    }
                } catch (IOException e) {
                    throw new UncheckedIOException(e);
                }
                items.add(new Handover.Payload(bytes.toByteArray(), false));
            }
        }
        return items;
    }

    /**
     * Tells every subscription that the partition changed here outside the numbered changes
     * ({@link Item#RESET}): this member just claimed it under a new epoch, or merged entries from
     * another copy. Subscribers learn of it without waiting for a change. Caller holds the
     * partition lock.
     */
    @Override
    public void rewritten(int partition) {
        locals.values().forEach(ofMap -> resetLocals(ofMap, partition));
        for (var e : outbound.entrySet()) {
            EventPosition at = null;
            for (Outbound out : e.getValue().all) {
                if (at == null) {
                    at = partitions.lastEvent(partition, e.getKey());
                }
                if (out.filter == null) {
                    out.offer(partition, new Item(partition, at.mark(), at.prior(), Item.RESET, null, null, null));
                } else if (out.open[partition]) {
                    Place place = out.place(partition);
                    EventPosition own = place.at(at.mark().epoch());
                    boolean gap = !place.certain && happened(at);
                    place.certain = true;
                    out.offer(
                            partition,
                            gap
                                    ? start(partition, own, true)
                                    : new Item(partition, own.mark(), own.prior(), Item.RESET, null, null, null));
                }
            }
        }
    }

    /** Registers the subscriptions received with a copy, of subscribers still in the view. */
    @Override
    public AfterMerge adopt(int partition, List<byte[]> items) {
        for (byte[] item : items) {
            Subscribe s;
            EventMark known = null;
            try {
                BoundedInput in = new BoundedInput(item);
                s = Subscribe.TYPE.reader().read(in);
                if (s.filter() != null) {
                    known = in.readBoolean() ? EventMark.read(in) : null;
                }
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
            if (running && membership.view().contains(s.subscriber().uuid())) {
                register(s, true);
                Outbound out = byId.get(s.id());
                if (out != null && known != null) {
                    EventMark place = known;
                    partitions.withLock(partition, () -> out.place(partition).note(place));
                }
            }
        }
        return AfterMerge.NONE;
    }

    private Message handleUnsubscribe(Unsubscribe u) {
        Outbound out = byId.get(u.id());
        if (out != null) drop(out);
        return new Ack();
    }

    private void drop(Outbound out) {
        synchronized (out) {
            out.closed = true;
            out.queue.clear();
            out.queuedBytes = 0;
        }
        Outbounds map = outbound.get(out.map);
        synchronized (map) {
            map.remove(out);
            byId.remove(out.id, out);
        }
    }

    /**
     * The subscriptions of one map. Those of a single key are also found by that key: a change costs nothing
     * for the subscriptions of the others. Changed under its monitor, read without it.
     */
    private static final class Outbounds {
        /** Held while a subscription is prepared, one at a time: reading its predicate may take long. */
        final Object registering = new Object();

        final CopyOnWriteArrayList<Outbound> all = new CopyOnWriteArrayList<>();
        /** Those that may want a change of any key. */
        final CopyOnWriteArrayList<Outbound> ofMap = new CopyOnWriteArrayList<>();
        /** Those of a single key, by stored key; no list is empty. */
        private final ConcurrentHashMap<ByteBuffer, CopyOnWriteArrayList<Outbound>> ofKeys = new ConcurrentHashMap<>();

        /** The subscriptions of this key alone. */
        List<Outbound> of(byte[] key) {
            List<Outbound> found = ofKeys.isEmpty() ? null : ofKeys.get(ByteBuffer.wrap(key));
            return found == null ? List.of() : found;
        }

        void add(Outbound out) {
            all.add(out);
            if (out.filter instanceof Maps.EventFilter.Key one) {
                ofKeys.computeIfAbsent(ByteBuffer.wrap(one.key()), k -> new CopyOnWriteArrayList<>())
                        .add(out);
            } else {
                ofMap.add(out);
            }
        }

        void remove(Outbound out) {
            all.remove(out);
            if (out.filter instanceof Maps.EventFilter.Key one) {
                ofKeys.computeIfPresent(ByteBuffer.wrap(one.key()), (k, list) -> {
                    list.remove(out);
                    return list.isEmpty() ? null : list;
                });
            } else {
                ofMap.remove(out);
            }
        }
    }

    /**
     * Where the stream of a filtered subscription stands in one partition, on a member that holds a
     * copy of it; guarded by the partition lock.
     */
    private static final class Place {
        /** As primary: the epoch claimed, and the events given out in it. */
        long epoch;

        long seq;
        /** As primary: the latest event of earlier epochs known at the claim. */
        EventMark prior = EventMark.NONE;
        /** The latest event known, given out here or heard from a primary. */
        EventMark known = EventMark.NONE;
        /** Whether {@link #known} counts every event given out before this member claims the partition. */
        boolean certain;

        /** Starts the stream at the place of the whole map's: it is never behind this one. */
        void start(EventPosition at) {
            epoch = at.mark().epoch();
            seq = at.mark().seq();
            prior = at.prior();
            known = known.max(seq > 0 ? at.mark() : prior);
            certain = true;
        }

        EventPosition at(long current) {
            if (current > epoch) {
                epoch = current;
                seq = 0;
                prior = known;
            }
            return new EventPosition(new EventMark(epoch, seq), prior);
        }

        EventPosition next(long current) {
            at(current);
            seq++;
            known = known.max(new EventMark(epoch, seq));
            return at(current);
        }

        void note(EventMark mark) {
            known = known.max(mark);
            certain = true;
        }
    }

    /** A change being tested on filters: its key and values are decoded once, when first needed. */
    private static final class Change {
        private final Maps.EventPredicates runtime;
        final EventType type;
        final byte[] key;
        final byte[] oldValue;
        final byte[] newValue;
        private Object decodedKey;
        private Object decodedOld;
        private Object decodedNew;

        Change(Maps.EventPredicates runtime, EventType type, byte[] key, byte[] oldValue, byte[] newValue) {
            this.runtime = runtime;
            this.type = type;
            this.key = key;
            this.oldValue = oldValue;
            this.newValue = newValue;
        }

        /** The change as every subscription without filter gets it. */
        Item at(int p, EventPosition position) {
            return new Item(p, position.mark(), position.prior(), (byte) type.ordinal(), key, oldValue, newValue);
        }

        boolean oldMatches(Maps.EventPredicate predicate) throws Exception {
            if (oldValue == null) return false;
            if (decodedOld == null) decodedOld = runtime.value(oldValue);
            return predicate.test(key(), decodedOld);
        }

        boolean newMatches(Maps.EventPredicate predicate) throws Exception {
            if (newValue == null) return false;
            if (decodedNew == null) decodedNew = runtime.value(newValue);
            return predicate.test(key(), decodedNew);
        }

        private Object key() throws Exception {
            if (decodedKey == null) decodedKey = runtime.key(key);
            return decodedKey;
        }
    }

    /** One subscription seen from a primary: the queue of events still to send to the subscriber. */
    private final class Outbound {
        final String id;
        final String map;
        final Member subscriber;
        final boolean includeValues;
        /** Whether the subscriber reads {@link Item#CLEARED}. */
        final boolean resets;
        /** The changes the subscription wants, {@code null} for all. */
        final Maps.EventFilter filter;
        /** The predicate of {@link #filter}, when it is one. */
        final Maps.EventPredicate predicate;
        /** Every data member had registered the subscription once: its subscriber counts on it. */
        volatile boolean established;
        /** The subscriber keeps the entries that match. */
        final boolean follows;
        /** Partitions whose events go to the queue; each guarded by its partition lock. */
        final boolean[] open;
        /** With a filter, where its own stream stands; each guarded by its partition lock. */
        final Place[] places;
        /** When a failure of {@link #predicate} was last logged. */
        private long failureLogged = Long.MIN_VALUE;

        final ArrayDeque<Item> queue = new ArrayDeque<>();
        /** About the bytes of {@link #queue}, see {@link #bytes}. */
        long queuedBytes;
        /**
         * For each partition, what the subscriber must still learn of the items dropped from the
         * full queue: a {@link Item#MARK} at the latest dropped place, then a dropped
         * {@link Item#RESET}. Sent ahead of the queue, whose items of the partition all come later.
         */
        final Item[] droppedMarks;

        final Item[] droppedResets;
        int dropped;
        boolean sending;
        boolean closed;

        Outbound(Subscribe s, Maps.EventPredicate predicate, int partitionCount) {
            this.id = s.id();
            this.map = s.map();
            this.subscriber = s.subscriber();
            this.includeValues = s.includeValues();
            this.resets = s.resets();
            this.filter = s.filter();
            this.predicate = predicate;
            this.established = s.established();
            this.follows = s.follows() && predicate != null;
            this.open = new boolean[partitionCount];
            this.places = filter == null ? null : new Place[partitionCount];
            this.droppedMarks = new Item[partitionCount];
            this.droppedResets = new Item[partitionCount];
        }

        /** Where this filtered subscription's stream stands; caller holds the partition lock. */
        Place place(int partition) {
            if (places[partition] == null) places[partition] = new Place();
            return places[partition];
        }

        /**
         * The item of a change for this filtered subscription, at the next place of its stream;
         * {@code null} when the filter leaves the change out. Caller holds the partition lock.
         */
        Item select(int p, long epoch, Change change) {
            if (follows) {
                return followed(p, epoch, change);
            }
            EventType type;
            if (filter instanceof Maps.EventFilter.Key one) {
                if (!Arrays.equals(one.key(), change.key)) {
                    return null;
                }
                type = change.type;
            } else {
                try {
                    type = transition(change);
                } catch (Exception | LinkageError | StackOverflowError | AssertionError e) {
                    failed(e);
                    // whether the change was selected is unknown: a place with no event, reported lost
                    EventPosition at = place(p).next(epoch);
                    return new Item(p, at.mark(), at.prior(), Item.MARK, null, null, null);
                }
                if (type == null) {
                    return null;
                }
            }
            EventPosition at = place(p).next(epoch);
            boolean whole = type == change.type;
            return new Item(
                    p,
                    at.mark(),
                    at.prior(),
                    (byte) type.ordinal(),
                    change.key,
                    whole || type == EventType.REMOVED ? change.oldValue : null,
                    whole || type == EventType.ADDED ? change.newValue : null);
        }

        /** {@link #select} for a followed map: what the entry is after the change. */
        private Item followed(int p, long epoch, Change change) {
            byte kind;
            try {
                kind = change.newMatches(predicate)
                        ? (byte) EventType.ADDED.ordinal()
                        : (byte) EventType.REMOVED.ordinal();
            } catch (Exception | LinkageError | StackOverflowError | AssertionError e) {
                failed(e);
                kind = Item.UNREADABLE;
            }
            if (kind == EventType.REMOVED.ordinal()) {
                try {
                    if (!change.oldMatches(predicate)) return null;
                } catch (Exception | LinkageError | StackOverflowError | AssertionError e) {
                    // not known whether the subscriber holds it: it is told in any case
                }
            }
            EventPosition at = place(p).next(epoch);
            return new Item(
                    p,
                    at.mark(),
                    at.prior(),
                    kind,
                    change.key,
                    null,
                    kind == EventType.ADDED.ordinal() ? change.newValue : null);
        }

        /** Queues a {@link Item#STATED} item, when the entry matches; caller holds the partition lock. */
        boolean state(int p, long epoch, byte[] key, byte[] value) {
            byte[] stated = value;
            try {
                if (!predicate.test(predicates.key(key), predicates.value(value))) return false;
            } catch (Exception | LinkageError | StackOverflowError | AssertionError e) {
                failed(e);
                stated = null;
            }
            EventPosition at = place(p).at(epoch);
            offer(p, new Item(p, at.mark(), at.prior(), Item.STATED, key, null, stated));
            return true;
        }

        /** What the change is to the set of entries that match the predicate; {@code null} for nothing. */
        private EventType transition(Change change) throws Exception {
            boolean before = change.oldMatches(predicate);
            boolean after = change.newMatches(predicate);
            if (before && after) return EventType.UPDATED;
            if (after) return EventType.ADDED;
            if (!before) return null;
            return change.newValue == null ? change.type : EventType.REMOVED;
        }

        private void failed(Throwable error) {
            long now = clock.millis();
            synchronized (this) {
                if (failureLogged != Long.MIN_VALUE && now - failureLogged < FAILURE_LOG_INTERVAL_MILLIS) {
                    return;
                }
                failureLogged = now;
            }
            LOG.log(
                    System.Logger.Level.WARNING,
                    () -> "The predicate of a listener of map '" + map + "' failed: "
                            + (follows
                                    ? "the entry is left out"
                                    : "the change is made, and reported lost to the listener")
                            + " (logged once a minute at most)",
                    error);
        }

        /** Keeps what the subscriber must learn of an item dropped from the queue; caller holds {@code this}. */
        void dropped(Item item) {
            int p = item.partition();
            if (item.isStated()) {
                item = item.asReset();
            }
            if (item.isReset()) {
                if (droppedResets[p] == null) dropped++;
                droppedResets[p] = item;
                return;
            }
            Item mark = item.isMark() || item.isStart() ? item : item.asMark();
            if (droppedMarks[p] == null) {
                dropped++;
                droppedMarks[p] = mark;
            } else if (mark.isStart() || droppedMarks[p].isStart()) {
                // the subscriber may never hear where the stream started: it cannot count what is dropped
                Item later = mark.mark().compareTo(droppedMarks[p].mark()) > 0 ? mark : droppedMarks[p];
                droppedMarks[p] = later.asGap();
            } else if (mark.mark().compareTo(droppedMarks[p].mark()) > 0) {
                droppedMarks[p] = mark;
            }
        }

        /** Forgets the reports of drops the subscriber acknowledged; caller holds {@code this}. */
        void reported(Set<Item> sent) {
            for (int p = 0; p < droppedMarks.length && dropped > 0; p++) {
                if (droppedMarks[p] != null && sent.contains(droppedMarks[p])) {
                    droppedMarks[p] = null;
                    dropped--;
                }
                if (droppedResets[p] != null && sent.contains(droppedResets[p])) {
                    droppedResets[p] = null;
                    dropped--;
                }
            }
        }

        /** Caller holds the partition lock. */
        void open(int partition) {
            open[partition] = true;
        }

        /** Queues an item of an open partition; caller holds the partition lock. */
        void offer(int partition, Item item) {
            if (!open[partition]) {
                return;
            }
            if (item.isReset() && !resets) {
                return; // a subscriber of the previous generation does not read it
            }
            synchronized (this) {
                if (closed) {
                    return;
                }
                Item queued = (item.isCleared() || item.isSooner()) && !resets
                        ? item.asMark()
                        : includeValues ? item : item.withoutValues();
                queue.addLast(queued);
                queuedBytes += bytes(queued);
                while (queue.size() > QUEUE_LIMIT || (queuedBytes > QUEUE_BYTES && queue.size() > 1)) {
                    Item oldest = queue.pollFirst();
                    queuedBytes -= bytes(oldest);
                    dropped(oldest); // the subscriber is told, ahead of the queue
                }
                if (!sending) {
                    sending = true;
                    scheduler.execute("map-events", () -> send(this));
                }
            }
        }
    }

    /** About the encoded bytes of {@code item}: its key and values, and a margin for the rest. */
    private static long bytes(Item item) {
        return 64L + length(item.key()) + length(item.oldValue()) + length(item.newValue());
    }

    private static int length(byte[] bytes) {
        return bytes == null ? 0 : bytes.length;
    }

    /** Sends the head of the queue; the next batch goes once this one is acknowledged. */
    private void send(Outbound out) {
        List<Item> batch;
        synchronized (out) {
            if (out.closed || (out.queue.isEmpty() && out.dropped == 0) || !running) {
                out.sending = false;
                return;
            }
            batch = new ArrayList<>(Math.min(BATCH, out.queue.size() + out.dropped));
            for (int p = 0; p < out.droppedMarks.length && out.dropped > 0 && batch.size() < BATCH; p++) {
                if (out.droppedMarks[p] != null) batch.add(out.droppedMarks[p]);
                if (out.droppedResets[p] != null && batch.size() < BATCH) batch.add(out.droppedResets[p]);
            }
            long bytes = 0;
            for (Item item : batch) {
                bytes += bytes(item);
            }
            for (Item item : out.queue) {
                if (batch.size() == BATCH || (!batch.isEmpty() && bytes + bytes(item) > Messenger.PIECE_BYTES)) {
                    break;
                }
                batch.add(item);
                bytes += bytes(item);
            }
        }
        Events events = new Events(out.id, batch, new Origin(membership.self().uuid(), process));
        if (isSelf(out.subscriber)) {
            Message answer = handleEvents(events);
            if (answer instanceof EventsAck) {
                acknowledged(out, batch, answer);
            } else if (running) {
                scheduler.schedule(RETRY, () -> send(out)); // the listener is behind
            }
            return;
        }
        messenger.request(out.subscriber.address(), events).whenComplete((answer, error) -> {
            if (answer instanceof EventsAck ack) {
                acknowledged(out, batch, ack);
            } else if (running) {
                scheduler.schedule(RETRY, () -> send(out)); // unreachable, or its listener is behind
            }
        });
    }

    private void acknowledged(Outbound out, List<Item> batch, Message answer) {
        if (answer instanceof EventsAck ack && !ack.known()) {
            drop(out);
            return;
        }
        Set<Item> sent = Collections.newSetFromMap(new IdentityHashMap<>());
        sent.addAll(batch);
        synchronized (out) {
            out.reported(sent);
            while (!out.queue.isEmpty() && sent.contains(out.queue.peekFirst())) {
                out.queuedBytes -= bytes(out.queue.pollFirst());
            }
        }
        scheduler.execute("map-events", () -> send(out));
    }

    // --- subscriber side ----------------------------------------------------------------------

    /** See {@link Maps#subscribe}. */
    Subscription subscribe(String map, boolean local, boolean includeValues, EventSink sink) {
        if (local) {
            Listener listener =
                    new Listener(ids.get(), map, true, null, includeValues, sink, partitions.partitionCount());
            locals.computeIfAbsent(map, m -> new CopyOnWriteArrayList<>()).add(listener);
            return listener;
        }
        return subscribe(map, null, includeValues, sink);
    }

    /** See {@link Maps#subscribe(String, Maps.EventFilter, boolean, EventSink)}; {@code null} filter for all changes. */
    Subscription subscribe(String map, Maps.EventFilter filter, boolean includeValues, EventSink sink) {
        return subscribe(map, filter, includeValues, sink, l -> {});
    }

    private Subscription subscribe(
            String map,
            Maps.EventFilter filter,
            boolean includeValues,
            EventSink sink,
            Consumer<? super Listener> started) {
        Listener listener =
                new Listener(ids.get(), map, false, filter, includeValues, sink, partitions.partitionCount());
        started.accept(listener);
        listeners.put(listener.id, listener);
        try {
            register(listener);
        } catch (RuntimeException e) {
            listener.close();
            throw e;
        }
        return listener;
    }

    /** A followed map, on its subscriber. */
    interface Following extends Subscription {
        /** What the primaries know it as. */
        String id();

        /** Tells its sink that the partition is in doubt, in the order of its other calls. */
        void doubt(int partition);
    }

    /** What the subscriber of a followed map is told besides the events, one call at a time. */
    interface FollowingSink extends EventSink {
        /** What the entry is now; {@code value} is {@code null} when the predicate failed on it. */
        void stated(int partition, byte[] key, byte[] value);

        /** See {@link Item#LOADED}. */
        void loaded(int partition, byte[] last, long request);

        /** Whether the partition waits for the end of this request. Called under the lock of the streams. */
        boolean awaits(int partition, long request);

        /** This member stops: nothing comes after. */
        void stopped();
    }

    /** See {@link Maps#follow}; {@code started} gets the subscription before the sink is first called. */
    Subscription follow(String map, Maps.EventFilter.Matching filter, FollowingSink sink, Consumer<Following> started) {
        return subscribe(map, filter, true, sink, started);
    }

    /** Registers the subscription with every data member, waiting until each acknowledged. */
    private void register(Listener listener) {
        long deadline = clock.nanos() + config.operationTimeout().toNanos();
        String refusal = null;
        while (true) {
            if (!running) {
                throw new LegioException("Legio node is stopped");
            }
            List<Member> missing = membership.joined()
                    ? membership.view().dataMembers().stream()
                            .filter(m -> !listener.registered.contains(m.uuid()))
                            .toList()
                    : null;
            if (missing != null && missing.isEmpty()) {
                listener.established = true;
                return;
            }
            if (missing != null) {
                List<CompletableFuture<Message>> calls = new ArrayList<>();
                for (Member m : missing) {
                    calls.add(subscribeAt(listener, m));
                }
                for (int i = 0; i < calls.size(); i++) {
                    try {
                        Message answer = scheduler.await(calls.get(i));
                        if (answer instanceof Ack) {
                            listener.registered.add(missing.get(i).uuid());
                        } else if (answer instanceof SubscribeRefused r) {
                            throw new LegioException(r.reason());
                        } else if (answer instanceof Failure f) {
                            refusal = f.message();
                        }
                    } catch (ExecutionException e) {
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        throw new LegioException("Interrupted", e);
                    }
                }
                if (missing.stream().allMatch(m -> listener.registered.contains(m.uuid()))) {
                    continue;
                }
            }
            if (clock.nanos() > deadline) {
                throw new LegioException("The listener of map '" + listener.map + "' was not registered by every data"
                        + " member within " + config.operationTimeout() + (refusal == null ? "" : ": " + refusal));
            }
            sleep(Duration.ofMillis(50));
        }
    }

    private CompletableFuture<Message> subscribeAt(Listener listener, Member member) {
        Subscribe subscribe = new Subscribe(
                listener.id,
                listener.map,
                listener.includeValues,
                membership.self(),
                true,
                listener.filter,
                listener.established,
                listener.sink instanceof FollowingSink);
        return isSelf(member)
                ? CompletableFuture.completedFuture(handleSubscribe(subscribe))
                : messenger.request(member.address(), subscribe);
    }

    /**
     * Names the map-wide subscriptions of this member to every data member, and sends again those that it does
     * not know: it joined, restarted, or dropped them. Meant to run every second.
     */
    public void refresh() {
        if (!membership.joined()) {
            return;
        }
        List<Listener> current = List.copyOf(listeners.values());
        current.forEach(Listener::turnAll);
        for (int from = 0; from < current.size(); from += Renew.LIMIT) {
            List<Listener> some = current.subList(from, Math.min(current.size(), from + Renew.LIMIT));
            Renew renew = new Renew(some.stream()
                    .map(l -> new Renew.Renewal(l.id, l.established))
                    .toList());
            for (Member m : membership.view().dataMembers()) {
                CompletableFuture<Message> answer = isSelf(m)
                        ? CompletableFuture.completedFuture(handleRenew(renew))
                        : messenger.request(m.address(), renew);
                answer.whenComplete((known, error) -> {
                    if (known instanceof Unknown unknown) renewed(some, m, Set.copyOf(unknown.ids()));
                });
            }
        }
    }

    /** The member has these subscriptions, but for the unknown ones: it is sent them. */
    private void renewed(List<Listener> subscriptions, Member member, Set<String> unknown) {
        for (Listener listener : subscriptions) {
            if (listener.closed) continue;
            if (!unknown.contains(listener.id)) {
                listener.registered.add(member.uuid());
                continue;
            }
            subscribeAt(listener, member).whenComplete((answer, error) -> {
                if (answer instanceof Ack && !listener.closed) {
                    listener.registered.add(member.uuid());
                }
            });
        }
    }

    private Message handleEvents(Events events) {
        Listener listener = listeners.get(events.id());
        if (listener == null) {
            return new EventsAck(false);
        }
        if (listener.behind()) {
            // not acknowledged: the primary keeps the events, sends them again, and past its own
            // limit tells this subscriber what it dropped
            return new Failure("The listener of map '" + listener.map + "' is behind");
        }
        listener.receive(events.items(), events.origin());
        return new EventsAck(true);
    }

    /** A call to a listener's sink, with about the bytes of the event it carries. */
    private record Call(Runnable run, long bytes) {}

    /** A subscription of this member. */
    private final class Listener implements Following {
        final String id;
        final String map;
        final boolean local;
        final Maps.EventFilter filter;
        final boolean includeValues;
        final EventSink sink;
        /** Data members that registered the subscription, by uuid. */
        final Set<String> registered = ConcurrentHashMap.newKeySet();
        /** Every data member registered the subscription once. */
        volatile boolean established;
        /** Where each partition's stream stands here; guarded by {@code this}. */
        final Stream[] streams;
        /** Calls to the sink, in order; guarded by itself. */
        final ArrayDeque<Call> pending = new ArrayDeque<>();
        /** About the bytes of the events in {@link #pending}; guarded by {@link #pending}. */
        long pendingBytes;
        /**
         * For a local subscription, events not queued because {@link #pending} was full, by
         * partition: reported lost once the listener caught up. Guarded by {@link #pending}.
         */
        final long[] overflow;

        int overflowing;

        boolean dispatching;
        volatile boolean closed;

        Listener(
                String id,
                String map,
                boolean local,
                Maps.EventFilter filter,
                boolean includeValues,
                EventSink sink,
                int partitionCount) {
            this.id = id;
            this.map = map;
            this.local = local;
            this.filter = filter;
            this.includeValues = includeValues;
            this.sink = sink;
            this.overflow = new long[partitionCount];
            this.streams = new Stream[partitionCount];
            for (int p = 0; p < partitionCount; p++) {
                streams[p] = new Stream();
            }
        }

        synchronized void receive(List<Item> items, Origin origin) {
            for (Item item : items) {
                Stream stream = streams[item.partition()];
                if (item.isStart()) {
                    start(item.partition(), stream, item, origin);
                    continue;
                }
                if (item.isReset()) {
                    // Outside the stream's order: the earlier primary's last events may still come.
                    reset(item.partition(), item.mark().epoch());
                    // Its place is where the stream stood: a primary that claims the partition knows
                    // the last place of the earlier epochs, and a change this subscriber missed
                    // there is reported lost even if the partition stays quiet.
                    item = item.asMark();
                }
                if (!stream.held.isEmpty()
                        && item.mark().epoch()
                                >= stream.held.getFirst().item().mark().epoch()) {
                    hold(item.partition(), stream, item, origin);
                } else {
                    accept(item.partition(), stream, item, origin);
                }
            }
        }

        /** Caller holds {@code this}. A primary opens the stream of this filtered subscription. */
        private void start(int p, Stream stream, Item item, Origin origin) {
            EventMark last = stream.last;
            if (last != null && item.mark().compareTo(last) <= 0) {
                // sent again, or nothing changed since; entries being stated went with the earlier stream
                if (sink instanceof FollowingSink) reset(p);
                behind(p, stream, item, origin);
                return;
            }
            if (item.isGap()) {
                lost(p, -1);
            }
            if (last != null && last.epoch() < item.mark().epoch()) {
                stream.previous = last;
            }
            stream.last = item.mark();
            stream.stands(origin);
            reset(p);
            release(p, stream);
        }

        /** Caller holds {@code this}. */
        private void accept(int p, Stream stream, Item item, Origin origin) {
            EventMark mark = item.mark();
            EventMark last = stream.last;
            if (last == null) {
                stream.last = mark;
                stream.stands(origin);
                reset(p); // values read before the stream started may come from an earlier primary
                emit(item);
                return;
            }
            boolean followed = sink instanceof FollowingSink;
            if (stream.isAnother(mark, origin) || followed && mark.compareTo(last) < 0) {
                behind(p, stream, item, origin);
                if (stream.last != last) {
                    if (item.isNumbered()) emit(item);
                    return;
                }
                if (followed || mark.epoch() == last.epoch()) {
                    return;
                }
            }
            if (mark.epoch() < last.epoch()) {
                // An earlier primary, already left behind here: its events beyond what was seen or
                // reported of its epoch are lost to this subscriber (delivering them now would break
                // the order of their keys).
                EventMark previous = stream.previous;
                // Late, or two members serve the partition (after a network split): what was
                // learned of it may be wrong either way.
                reset(p);
                if (item.isNumbered()
                        && previous != null
                        && mark.epoch() == previous.epoch()
                        && mark.seq() > previous.seq()) {
                    lost(p, mark.seq() - previous.seq());
                    stream.previous = mark;
                }
                return;
            }
            if (mark.epoch() == last.epoch()) {
                if (mark.seq() < last.seq() || mark.seq() == last.seq() && !item.isStated()) {
                    return; // sent again
                }
                long missing = mark.seq() - last.seq() - (item.isNumbered() ? 1 : 0);
                if (missing > 0) {
                    lost(p, missing);
                }
                stream.last = mark;
                stream.stands(origin);
                emit(item);
                release(p, stream);
                return;
            }
            if (item.prior().compareTo(last) > 0) {
                // The earlier primary's last events may still be on their way: wait for them.
                hold(p, stream, item, origin);
                return;
            }
            enterEpoch(p, stream, item, origin);
        }

        /**
         * Caller holds {@code this}. An item that does not come after the place of the stream: late, or of a
         * primary that knows nothing of the later places, as every copy was lost, or a split left it none.
         * The stream goes back to such a primary ({@link #turn}), which it tells by the partition table, or,
         * for a followed map, by the end of the request the partition waits for.
         */
        private void behind(int p, Stream stream, Item item, Origin origin) {
            if (sink instanceof FollowingSink following
                    && item.kind() == Item.LOADED
                    && item.request() > stream.request
                    && following.awaits(p, item.request())) {
                stream.request = item.request();
                turn(p, stream, item.mark(), origin);
            } else if (stream.isAnother(item.mark(), origin)) {
                stream.other = item.mark();
                stream.otherOrigin = origin;
                turnIfServed(p, stream);
            }
        }

        /**
         * Caller holds {@code this}. Goes back to {@link Stream#other} once its member is the primary. In a
         * lower epoch it may only be late, the table not being up to date here: it waits until the member
         * whose place is kept has left. An earlier process of the same member has.
         */
        private void turnIfServed(int p, Stream stream) {
            Origin origin = stream.otherOrigin;
            Member primary = partitions.table().primary(p);
            if (primary == null || !primary.uuid().equals(origin.member())) {
                return;
            }
            String left = stream.origin.member();
            if (stream.other.epoch() == stream.last.epoch()
                    || left.equals(origin.member())
                    || !membership.view().contains(left)) {
                turn(p, stream, stream.other, origin);
            }
        }

        /** Tries again for the partitions where another primary was heard, the table or the view having changed. */
        synchronized void turnAll() {
            for (int p = 0; p < streams.length; p++) {
                if (streams[p].other != null) {
                    turnIfServed(p, streams[p]);
                }
            }
        }

        /**
         * Caller holds {@code this}. The stream goes on from an earlier place. The subscriber may have missed
         * events of the primaries it leaves, and those of the new one before that place.
         */
        private void turn(int p, Stream stream, EventMark mark, Origin origin) {
            stream.last = mark;
            stream.previous = null;
            stream.stands(origin);
            stream.held.clear();
            stream.round++;
            lost(p, -1);
            reset(p);
        }

        /** Caller holds {@code this}; the item starts a new epoch whose prior this subscriber has seen. */
        private void enterEpoch(int p, Stream stream, Item item, Origin origin) {
            long missing = item.mark().seq() - (item.isNumbered() ? 1 : 0);
            if (missing > 0) {
                lost(p, missing);
            }
            stream.previous = stream.last;
            stream.last = item.mark();
            stream.stands(origin);
            // A new primary: it may not hold every change seen here (written by a primary that
            // crashed before replicating them), nor every value read from the earlier one.
            reset(p);
            emit(item);
            release(p, stream);
        }

        /**
         * Caller holds {@code this}. Keeps an item of a later epoch, in the order of the marks; a new
         * head starts a new wait.
         */
        private void hold(int p, Stream stream, Item item, Origin origin) {
            List<Held> held = stream.held;
            int i = 0;
            while (i < held.size() && held.get(i).item().mark().compareTo(item.mark()) < 0) {
                i++;
            }
            if (i < held.size() && held.get(i).item().mark().equals(item.mark())) {
                return; // sent again
            }
            held.add(i, new Held(item, origin));
            if (i == 0) {
                long round = ++stream.round;
                scheduler.schedule(config.callTimeout(), () -> giveUp(p, round));
            }
        }

        /**
         * Caller holds {@code this}. Lets the held items go, in order, once the earlier epochs
         * caught up.
         */
        private void release(int p, Stream stream) {
            boolean released = false;
            while (!stream.held.isEmpty()) {
                Held head = stream.held.getFirst();
                Item first = head.item();
                if (first.mark().epoch() > stream.last.epoch() && first.prior().compareTo(stream.last) > 0) {
                    if (released) {
                        long round = ++stream.round; // a new head: a new wait
                        scheduler.schedule(config.callTimeout(), () -> giveUp(p, round));
                    }
                    return;
                }
                released = true;
                stream.held.removeFirst();
                stream.round++;
                accept(p, stream, first, head.origin());
            }
        }

        /** The earlier primary's last events did not come: report them lost and go on. */
        private synchronized void giveUp(int p, long round) {
            Stream stream = streams[p];
            if (stream.round != round || stream.held.isEmpty()) {
                return;
            }
            EventMark prior = stream.held.getFirst().item().prior();
            lost(p, prior.epoch() == stream.last.epoch() ? prior.seq() - stream.last.seq() : -1);
            stream.last = prior;
            release(p, stream);
        }

        private void emit(Item item) {
            if (item.isStated() || item.kind() == Item.UNREADABLE) {
                tell(item);
            } else if (item.isCleared()) {
                reset(item.partition());
            } else if (item.isSooner()) {
                enqueue(() -> sink.expiresSooner(item.key()), bytes(item));
            } else if (!item.isMark()) {
                EventType type = EventType.values()[item.kind()];
                deliver(new Event(type, item.key(), item.oldValue(), item.newValue()));
            }
        }

        private void tell(Item item) {
            if (!(sink instanceof FollowingSink following)) {
                return;
            }
            if (item.kind() == Item.LOADED) {
                Stream stream = streams[item.partition()];
                stream.request = Math.max(stream.request, item.request());
                enqueue(() -> following.loaded(item.partition(), item.key(), item.request()));
            } else {
                enqueue(() -> following.stated(item.partition(), item.key(), item.newValue()), bytes(item));
            }
        }

        @Override
        public String id() {
            return id;
        }

        @Override
        public void doubt(int partition) {
            enqueue(() -> sink.reset(partition, 0));
        }

        /** The last call, made at once or after the one in progress: this member's tasks end now. */
        void stopped() {
            if (!(sink instanceof FollowingSink following) || closed) {
                return;
            }
            synchronized (pending) {
                pending.clear();
                pendingBytes = 0;
                pending.addLast(new Call(following::stopped, 0));
                if (dispatching) {
                    return;
                }
                dispatching = true;
            }
            dispatch();
        }

        private void lost(int p, long count) {
            LOG.log(
                    System.Logger.Level.WARNING,
                    () -> "Listener of map '" + map + "': " + (count < 0 ? "some" : count) + " event(s) of partition "
                            + p + " lost");
            enqueue(() -> sink.lost(p, count));
        }

        /** Caller holds {@code this}; the stream's epoch is the one it now stands in. */
        private void reset(int p) {
            reset(p, streams[p].last.epoch());
        }

        private void reset(int p, long epoch) {
            enqueue(() -> sink.reset(p, epoch));
        }

        void deliver(Event event) {
            // A member of the previous generation ignores the filter and sends every change.
            if (filter instanceof Maps.EventFilter.Key one && !Arrays.equals(one.key(), event.key())) {
                return;
            }
            enqueue(
                    () -> sink.event(event),
                    64L + length(event.key()) + length(event.oldValue()) + length(event.newValue()));
        }

        /**
         * Delivers an event of a local subscription, published by this member as primary; when the
         * listener is {@value #QUEUE_LIMIT} calls or {@value #QUEUE_BYTES} bytes behind, counts it
         * lost instead.
         */
        void deliverLocal(int p, Event event) {
            synchronized (pending) {
                if (full()) {
                    if (overflow[p]++ == 0) overflowing++;
                    return;
                }
            }
            deliver(event);
        }

        /**
         * Whether the listener has {@value #QUEUE_LIMIT} calls or {@value #QUEUE_BYTES} bytes or more
         * still to run: a remote primary waits.
         */
        boolean behind() {
            synchronized (pending) {
                return full();
            }
        }

        /** Caller holds {@link #pending}. */
        private boolean full() {
            return pending.size() >= QUEUE_LIMIT || pendingBytes >= QUEUE_BYTES;
        }

        private void enqueue(Runnable call) {
            enqueue(call, 0);
        }

        private void enqueue(Runnable call, long bytes) {
            if (closed) {
                return;
            }
            synchronized (pending) {
                pending.addLast(new Call(call, bytes));
                pendingBytes += bytes;
                if (dispatching) {
                    return;
                }
                dispatching = true;
            }
            scheduler.execute("map-listener", this::dispatch);
        }

        private void dispatch() {
            while (true) {
                Runnable call;
                synchronized (pending) {
                    if (pending.isEmpty() && overflowing > 0) {
                        reportOverflow();
                    }
                    Call next = pending.pollFirst();
                    if (next == null) {
                        dispatching = false;
                        return;
                    }
                    pendingBytes -= next.bytes();
                    call = next.run();
                }
                if (closed) {
                    continue;
                }
                try {
                    call.run();
                } catch (RuntimeException e) {
                    LOG.log(System.Logger.Level.WARNING, "A listener of map '" + map + "' failed", e);
                }
            }
        }

        /** Queues the losses counted while the listener was behind; caller holds {@link #pending}. */
        private void reportOverflow() {
            for (int p = 0; p < overflow.length; p++) {
                long count = overflow[p];
                if (count > 0) {
                    int partition = p;
                    LOG.log(
                            System.Logger.Level.WARNING,
                            () -> "Local listener of map '" + map + "' too slow: " + count + " event(s) of partition "
                                    + partition + " lost");
                    pending.addLast(new Call(() -> sink.lost(partition, count), 0));
                    overflow[p] = 0;
                }
            }
            overflowing = 0;
        }

        @Override
        public void close() {
            if (closed) {
                return;
            }
            closed = true;
            if (local) {
                CopyOnWriteArrayList<Listener> list = locals.get(map);
                if (list != null) {
                    list.remove(this);
                }
                return;
            }
            listeners.remove(id);
            if (!membership.joined()) {
                return;
            }
            Unsubscribe unsubscribe = new Unsubscribe(id);
            for (Member m : membership.view().dataMembers()) {
                if (isSelf(m)) {
                    handleUnsubscribe(unsubscribe);
                } else {
                    messenger.request(m.address(), unsubscribe);
                }
            }
        }
    }

    /** An item that waits for the last events of an earlier epoch, and who sent it. */
    private record Held(Item item, Origin origin) {}

    /** One partition's stream, as a subscriber sees it. */
    private static final class Stream {
        /** The last place seen; {@code null} before any. */
        EventMark last;
        /** The last place seen or reported lost in the epoch before {@link #last}'s. */
        EventMark previous;
        /** Items of a later epoch, waiting for the earlier epoch's last events. */
        final List<Held> held = new ArrayList<>();
        /** Identifies the current wait, so that an old timer does nothing. */
        long round;
        /** Of a followed map, the latest request whose end was read. */
        long request;
        /** Who gave {@link #last}; {@code null} for a member that does not say. */
        Origin origin;
        /**
         * The latest place read from another member that does not come after {@link #last}, {@code null}
         * when none was since the last item accepted.
         */
        EventMark other;

        Origin otherOrigin;

        /** {@link #last} was given by {@code origin}. */
        void stands(Origin origin) {
            this.origin = origin;
            other = null;
            otherOrigin = null;
        }

        /** Whether the place is of another member than {@link #last}, and not of a later epoch. */
        boolean isAnother(EventMark mark, Origin by) {
            return by != null && origin != null && mark.epoch() <= last.epoch() && !by.equals(origin);
        }
    }

    // --- membership ---------------------------------------------------------------------------

    @Override
    public void viewChanged(ClusterView previous, ClusterView view) {
        for (Outbounds map : outbound.values()) {
            for (Outbound o : map.all) {
                if (!view.contains(o.subscriber.uuid())) {
                    drop(o);
                }
            }
        }
        for (Listener l : listeners.values()) {
            l.registered.removeIf(uuid -> !view.contains(uuid));
        }
    }

    @Override
    public void memberRestarted(Member member) {
        for (Outbounds map : outbound.values()) {
            for (Outbound o : map.all) {
                if (o.subscriber.uuid().equals(member.uuid())) {
                    drop(o);
                }
            }
        }
        for (Listener l : listeners.values()) {
            l.registered.remove(member.uuid());
        }
    }

    private boolean isSelf(Member m) {
        return m != null && m.uuid().equals(membership.self().uuid());
    }

    private void sleep(Duration duration) {
        try {
            scheduler.sleep(duration);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new LegioException("Interrupted", e);
        }
    }
}
