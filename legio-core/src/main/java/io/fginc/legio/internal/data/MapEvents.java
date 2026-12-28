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
import io.fginc.legio.internal.data.EventMessages.Subscribe;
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
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutionException;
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
 * <p><b>Registration.</b> A subscription is sent to every data member, and sent again every second
 * ({@link #refresh}): a member that joins, restarts or dropped the subscription (it thought the
 * subscriber gone) registers it again. Registering takes each partition's lock in turn and queues a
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
 * <p><b>Local</b> subscriptions get the events of the partitions this member is primary for, in
 * the publishing order, without network nor numbering.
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

    /** Delay before sending a batch again after a failure. */
    static final Duration RETRY = Duration.ofMillis(200);

    private final LegioConfig config;
    private final Clock clock;
    private final Scheduler scheduler;
    private final Membership membership;
    private final PartitionService partitions;
    private final Messenger messenger;
    private final Supplier<String> ids;

    /** Map-wide subscriptions of this member, by id. */
    private final ConcurrentHashMap<String, Listener> listeners = new ConcurrentHashMap<>();
    /** Local subscriptions of this member, by map. */
    private final ConcurrentHashMap<String, CopyOnWriteArrayList<Listener>> locals = new ConcurrentHashMap<>();
    /** Subscriptions this member sends events to, as a primary, by map. */
    private final ConcurrentHashMap<String, CopyOnWriteArrayList<Outbound>> outbound = new ConcurrentHashMap<>();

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
    }

    public void registerHandlers() {
        messenger.register(EventsAck.TYPE);
        messenger.register(Subscribe.TYPE, this::handleSubscribe);
        messenger.register(Unsubscribe.TYPE, this::handleUnsubscribe);
        messenger.register(Events.TYPE, this::handleEvents);
    }

    public void stop() {
        running = false;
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
        for (CopyOnWriteArrayList<Outbound> list : outbound.values()) {
            for (Outbound out : list) {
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
     * @return the mark given out, for the backups
     */
    EventMark publish(int p, String map, EventType type, byte[] key, byte[] oldValue, byte[] newValue) {
        EventPosition position = partitions.nextEvent(p, map);
        CopyOnWriteArrayList<Outbound> remote = outbound.get(map);
        CopyOnWriteArrayList<Listener> local = locals.get(map);
        if (remote != null && !remote.isEmpty()) {
            Item item = new Item(p, position.mark(), position.prior(), (byte) type.ordinal(), key, oldValue, newValue);
            for (Outbound out : remote) {
                out.offer(p, item);
            }
        }
        if (local != null) {
            for (Listener l : local) {
                l.deliverLocal(
                        p, new Event(type, key, l.includeValues ? oldValue : null, l.includeValues ? newValue : null));
            }
        }
        return position.mark();
    }

    /**
     * Gives out a place in the partition's stream for the clearing of the map, and queues it for
     * the map-wide subscriptions ({@link Item#CLEARED}): their subscribers forget what they knew
     * of the partition. Called by the primary under the partition lock. Local listeners get
     * nothing, as {@code clear} publishes no event.
     *
     * @return the mark given out
     */
    EventMark cleared(int p, String map) {
        EventPosition position = partitions.nextEvent(p, map);
        CopyOnWriteArrayList<Outbound> remote = outbound.get(map);
        if (remote != null && !remote.isEmpty()) {
            Item item = new Item(p, position.mark(), position.prior(), Item.CLEARED, null, null, null);
            for (Outbound out : remote) {
                out.offer(p, item);
            }
        }
        return position.mark();
    }

    /** Subscriptions, local or remote, that get the map's events from this member as primary. */
    int subscriptions(String map) {
        CopyOnWriteArrayList<Outbound> remote = outbound.get(map);
        CopyOnWriteArrayList<Listener> local = locals.get(map);
        return (remote == null ? 0 : remote.size()) + (local == null ? 0 : local.size());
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
        CopyOnWriteArrayList<Outbound> list = outbound.computeIfAbsent(s.map(), m -> new CopyOnWriteArrayList<>());
        Outbound out;
        synchronized (list) {
            for (Outbound o : list) {
                if (o.id.equals(s.id())) {
                    return new Ack();
                }
            }
            out = new Outbound(
                    s.id(), s.map(), s.subscriber(), s.includeValues(), s.resets(), partitions.partitionCount());
            list.add(out);
        }
        // Opened partition by partition under its lock: from its mark on, every event of the
        // partition reaches the queue.
        for (int p = 0; p < partitions.partitionCount(); p++) {
            int partition = p;
            partitions.withLock(p, () -> {
                out.open(partition);
                if (partitions.serves(partition)) {
                    EventPosition at = partitions.lastEvent(partition, s.map());
                    out.offer(partition, new Item(partition, at.mark(), at.prior(), Item.MARK, null, null, null));
                }
            });
        }
        return new Ack();
    }

    /** The subscriptions this member queues events for, passed with each copy it gives. */
    @Override
    public List<Handover.Payload> export(int partition) {
        List<Handover.Payload> items = new ArrayList<>();
        for (CopyOnWriteArrayList<Outbound> list : outbound.values()) {
            for (Outbound o : list) {
                synchronized (o) {
                    if (o.closed) {
                        continue;
                    }
                }
                ByteArrayOutputStream bytes = new ByteArrayOutputStream();
                try (DataOutputStream out = new DataOutputStream(bytes)) {
                    new Subscribe(o.id, o.map, o.includeValues, o.subscriber, o.resets).write(out);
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
        for (var e : outbound.entrySet()) {
            EventPosition at = null;
            for (Outbound out : e.getValue()) {
                if (at == null) {
                    at = partitions.lastEvent(partition, e.getKey());
                }
                out.offer(partition, new Item(partition, at.mark(), at.prior(), Item.RESET, null, null, null));
            }
        }
    }

    /** Registers the subscriptions received with a copy, of subscribers still in the view. */
    @Override
    public AfterMerge adopt(int partition, List<byte[]> items) {
        for (byte[] item : items) {
            Subscribe s;
            try {
                s = Subscribe.TYPE.reader().read(new BoundedInput(item));
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
            if (running && membership.view().contains(s.subscriber().uuid())) {
                handleSubscribe(s);
            }
        }
        return AfterMerge.NONE;
    }

    private Message handleUnsubscribe(Unsubscribe u) {
        for (CopyOnWriteArrayList<Outbound> list : outbound.values()) {
            for (Outbound o : list) {
                if (o.id.equals(u.id())) {
                    drop(o);
                }
            }
        }
        return new Ack();
    }

    private void drop(Outbound out) {
        synchronized (out) {
            out.closed = true;
            out.queue.clear();
            out.queuedBytes = 0;
        }
        CopyOnWriteArrayList<Outbound> list = outbound.get(out.map);
        if (list != null) {
            list.remove(out);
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
        /** Partitions whose events go to the queue; each guarded by its partition lock. */
        final boolean[] open;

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

        Outbound(String id, String map, Member subscriber, boolean includeValues, boolean resets, int partitionCount) {
            this.id = id;
            this.map = map;
            this.subscriber = subscriber;
            this.includeValues = includeValues;
            this.resets = resets;
            this.open = new boolean[partitionCount];
            this.droppedMarks = new Item[partitionCount];
            this.droppedResets = new Item[partitionCount];
        }

        /** Keeps what the subscriber must learn of an item dropped from the queue; caller holds {@code this}. */
        void dropped(Item item) {
            int p = item.partition();
            if (item.isReset()) {
                if (droppedResets[p] == null) dropped++;
                droppedResets[p] = item;
                return;
            }
            Item mark = item.isMark() ? item : item.asMark();
            if (droppedMarks[p] == null) {
                dropped++;
                droppedMarks[p] = mark;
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
                Item queued = item.isCleared() && !resets ? item.asMark() : includeValues ? item : item.withoutValues();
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
        Events events = new Events(out.id, batch);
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
        Listener listener = new Listener(ids.get(), map, local, includeValues, sink, partitions.partitionCount());
        if (local) {
            locals.computeIfAbsent(map, m -> new CopyOnWriteArrayList<>()).add(listener);
            return listener;
        }
        listeners.put(listener.id, listener);
        try {
            register(listener);
        } catch (RuntimeException e) {
            listener.close();
            throw e;
        }
        return listener;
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
        Subscribe subscribe = new Subscribe(listener.id, listener.map, listener.includeValues, membership.self(), true);
        return isSelf(member)
                ? CompletableFuture.completedFuture(handleSubscribe(subscribe))
                : messenger.request(member.address(), subscribe);
    }

    /**
     * Sends every map-wide subscription of this member to every data member again: a member that
     * joined, restarted, or dropped it registers it. Meant to run every second.
     */
    public void refresh() {
        if (!membership.joined()) {
            return;
        }
        for (Listener listener : listeners.values()) {
            for (Member m : membership.view().dataMembers()) {
                subscribeAt(listener, m).whenComplete((answer, error) -> {
                    if (answer instanceof Ack && !listener.closed) {
                        listener.registered.add(m.uuid());
                    }
                });
            }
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
        listener.receive(events.items());
        return new EventsAck(true);
    }

    /** A call to a listener's sink, with about the bytes of the event it carries. */
    private record Call(Runnable run, long bytes) {}

    /** A subscription of this member. */
    private final class Listener implements Subscription {
        final String id;
        final String map;
        final boolean local;
        final boolean includeValues;
        final EventSink sink;
        /** Data members that registered the subscription, by uuid. */
        final Set<String> registered = ConcurrentHashMap.newKeySet();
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

        Listener(String id, String map, boolean local, boolean includeValues, EventSink sink, int partitionCount) {
            this.id = id;
            this.map = map;
            this.local = local;
            this.includeValues = includeValues;
            this.sink = sink;
            this.overflow = new long[partitionCount];
            this.streams = new Stream[partitionCount];
            for (int p = 0; p < partitionCount; p++) {
                streams[p] = new Stream();
            }
        }

        synchronized void receive(List<Item> items) {
            for (Item item : items) {
                Stream stream = streams[item.partition()];
                if (item.isReset()) {
                    // Outside the stream's order: the earlier primary's last events may still come.
                    reset(item.partition(), item.mark().epoch());
                    // Its place is where the stream stood: a primary that claims the partition knows
                    // the last place of the earlier epochs, and a change this subscriber missed
                    // there is reported lost even if the partition stays quiet.
                    item = item.asMark();
                }
                if (!stream.held.isEmpty()
                        && item.mark().epoch() >= stream.held.getFirst().mark().epoch()) {
                    hold(item.partition(), stream, item);
                } else {
                    accept(item.partition(), stream, item);
                }
            }
        }

        /** Caller holds {@code this}. */
        private void accept(int p, Stream stream, Item item) {
            EventMark mark = item.mark();
            EventMark last = stream.last;
            if (last == null) {
                stream.last = mark;
                reset(p); // values read before the stream started may come from an earlier primary
                emit(item);
                return;
            }
            if (mark.epoch() < last.epoch()) {
                // An earlier primary, already left behind here: its events beyond what was seen or
                // reported of its epoch are lost to this subscriber (delivering them now would break
                // the order of their keys).
                EventMark previous = stream.previous;
                // Late, or two members serve the partition (after a network split): what was
                // learned of it may be wrong either way.
                reset(p);
                if (!item.isMark()
                        && previous != null
                        && mark.epoch() == previous.epoch()
                        && mark.seq() > previous.seq()) {
                    lost(p, mark.seq() - previous.seq());
                    stream.previous = mark;
                }
                return;
            }
            if (mark.epoch() == last.epoch()) {
                if (mark.seq() <= last.seq()) {
                    return; // sent again
                }
                long missing = mark.seq() - last.seq() - (item.isMark() ? 0 : 1);
                if (missing > 0) {
                    lost(p, missing);
                }
                stream.last = mark;
                emit(item);
                release(p, stream);
                return;
            }
            if (item.prior().compareTo(last) > 0) {
                // The earlier primary's last events may still be on their way: wait for them.
                hold(p, stream, item);
                return;
            }
            enterEpoch(p, stream, item);
        }

        /** Caller holds {@code this}; the item starts a new epoch whose prior this subscriber has seen. */
        private void enterEpoch(int p, Stream stream, Item item) {
            long missing = item.mark().seq() - (item.isMark() ? 0 : 1);
            if (missing > 0) {
                lost(p, missing);
            }
            stream.previous = stream.last;
            stream.last = item.mark();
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
        private void hold(int p, Stream stream, Item item) {
            List<Item> held = stream.held;
            int i = 0;
            while (i < held.size() && held.get(i).mark().compareTo(item.mark()) < 0) {
                i++;
            }
            if (i < held.size() && held.get(i).mark().equals(item.mark())) {
                return; // sent again
            }
            held.add(i, item);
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
                Item first = stream.held.getFirst();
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
                accept(p, stream, first);
            }
        }

        /** The earlier primary's last events did not come: report them lost and go on. */
        private synchronized void giveUp(int p, long round) {
            Stream stream = streams[p];
            if (stream.round != round || stream.held.isEmpty()) {
                return;
            }
            EventMark prior = stream.held.getFirst().prior();
            lost(p, prior.epoch() == stream.last.epoch() ? prior.seq() - stream.last.seq() : -1);
            stream.last = prior;
            release(p, stream);
        }

        private void emit(Item item) {
            if (item.isCleared()) {
                reset(item.partition());
            } else if (!item.isMark()) {
                EventType type = EventType.values()[item.kind()];
                deliver(new Event(type, item.key(), item.oldValue(), item.newValue()));
            }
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

    /** One partition's stream, as a subscriber sees it. */
    private static final class Stream {
        /** The last place seen; {@code null} before any. */
        EventMark last;
        /** The last place seen or reported lost in the epoch before {@link #last}'s. */
        EventMark previous;
        /** Items of a later epoch, waiting for the earlier epoch's last events. */
        final List<Item> held = new ArrayList<>();
        /** Identifies the current wait, so that an old timer does nothing. */
        long round;
    }

    // --- membership ---------------------------------------------------------------------------

    @Override
    public void viewChanged(ClusterView previous, ClusterView view) {
        for (CopyOnWriteArrayList<Outbound> list : outbound.values()) {
            for (Outbound o : list) {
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
        for (CopyOnWriteArrayList<Outbound> list : outbound.values()) {
            for (Outbound o : list) {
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
