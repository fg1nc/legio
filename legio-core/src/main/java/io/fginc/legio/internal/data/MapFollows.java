package io.fginc.legio.internal.data;

import io.fginc.legio.LegioConfig;
import io.fginc.legio.Member;
import io.fginc.legio.api.LegioException;
import io.fginc.legio.internal.cluster.Membership;
import io.fginc.legio.internal.data.FollowMessages.Load;
import io.fginc.legio.internal.data.FollowMessages.LoadAnswer;
import io.fginc.legio.internal.data.FollowMessages.Start;
import io.fginc.legio.internal.net.Messenger;
import io.fginc.legio.internal.partition.PartitionService;
import io.fginc.legio.internal.partition.PartitionTable;
import io.fginc.legio.internal.time.Scheduler;
import io.fginc.legio.spi.Clock;
import io.fginc.legio.spi.Message;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Followed maps ({@link Maps#follow}), both ends, on top of the filtered subscriptions of {@link MapEvents}.
 *
 * <p><b>One stream.</b> The state of a partition and its changes come in one ordered stream. A subscriber
 * that needs the state asks the primary to state its entries ({@link Load}); the primary reads them piece by
 * piece and queues each piece behind the changes made before it, under one hold of the partition lock. The
 * subscriber applies what it reads in order: a change made before an entry was stated comes before it, one
 * made after comes after.
 *
 * <p><b>Pass.</b> A partition is loaded in passes. A pass starts when the stream does, and each time
 * something may be missing: events lost, a new epoch, a copy merged, the map cleared
 * ({@link MapEvents.FollowingSink#lost}, {@link MapEvents.FollowingSink#reset}). It ends with the
 * {@link EventMessages.Item#LOADED} of its last request; one of an earlier request is ignored.
 *
 * <p><b>Pace.</b> One request at a time to each primary, which states at most {@link #ENTRIES} entries for
 * it: a load never fills the queue of the events by itself. A partition starts a pass at most every
 * {@link #PASS_INTERVAL}, whatever is lost. A request refused or unanswered is sent again after
 * {@link #RETRY}, then less and less often, for as long as it takes.
 *
 * <p>A partition without primary, or with another one than the one that stated it, is put in doubt by
 * {@link #refresh}, and so is a map without its read quorum: when a network split ends, the primary that stays
 * may have nothing to tell, yet it is not the one that was asked.
 */
final class MapFollows {

    /** Entries stated for one request, about: it stops after the piece that reaches them. */
    static final int ENTRIES = 1000;

    /** Keys of one partition looked up at a time, and keys read under one hold of its lock. */
    private static final int KEYS = 10_000;

    private static final int PIECE = 100;

    /** Bytes read under one hold of the lock, and for one request. */
    private static final int LOCKED_BYTES = 256 << 10;

    private static final long REQUEST_BYTES = 4L * Messenger.PIECE_BYTES;

    static final Duration PASS_INTERVAL = Duration.ofMillis(500);
    static final Duration RETRY = Duration.ofMillis(200);
    static final Duration LONGEST_RETRY = Duration.ofSeconds(5);

    private final LegioConfig config;
    private final Clock clock;
    private final Scheduler scheduler;
    private final Membership membership;
    private final PartitionService partitions;
    private final Messenger messenger;
    private final MapEvents events;
    private final MapService maps;
    private final Set<Follow> follows = ConcurrentHashMap.newKeySet();

    MapFollows(
            LegioConfig config,
            Clock clock,
            Scheduler scheduler,
            Membership membership,
            PartitionService partitions,
            Messenger messenger,
            MapEvents events,
            MapService maps) {
        this.config = config;
        this.clock = clock;
        this.scheduler = scheduler;
        this.membership = membership;
        this.partitions = partitions;
        this.messenger = messenger;
        this.events = events;
        this.maps = maps;
    }

    void registerHandlers() {
        messenger.register(LoadAnswer.TYPE);
        messenger.register(Load.TYPE, this::handle);
    }

    // --- subscriber -------------------------------------------------------------------------------

    /** See {@link Maps#follow}. */
    Maps.Subscription follow(String map, Maps.EventFilter.Matching filter, Maps.FollowSink sink) {
        Follow follow = new Follow(map, sink);
        follows.add(follow);
        try {
            events.follow(map, filter, follow, subscription -> follow.subscription = subscription);
        } catch (RuntimeException e) {
            follow.close();
            throw e;
        }
        return follow;
    }

    /** Puts in doubt the partitions whose primary is not the one that stated them; meant to run every second. */
    void refresh() {
        for (Follow follow : follows) {
            follow.check();
        }
    }

    /** A request on its way, or whose entries are still to come. */
    private static final class Call {
        final Member member;
        final List<Start> starts = new ArrayList<>();
        /** Partitions whose end was not read yet. */
        int open;

        Call(Member member) {
            this.member = member;
        }
    }

    /** One followed map. The sink is called without its lock, by the thread of the subscription's calls. */
    private final class Follow implements MapEvents.FollowingSink, Maps.Subscription {
        final String map;
        final Maps.FollowSink sink;
        volatile MapEvents.Following subscription;
        volatile boolean closed;

        // guarded by this
        final Part[] parts;
        int remaining;
        /** The request each primary is answering, by uuid. */
        final Map<String, Call> calls = new HashMap<>();
        /** Requests that failed in a row. */
        int failures;
        /** When {@link #ask} runs next, {@link Long#MAX_VALUE} when no timer is set. */
        long wakeAt = Long.MAX_VALUE;

        Follow(String map, Maps.FollowSink sink) {
            this.map = map;
            this.sink = sink;
            this.parts = new Part[partitions.partitionCount()];
            for (int p = 0; p < parts.length; p++) parts[p] = new Part();
            this.remaining = parts.length;
        }

        // the calls of the subscription, one at a time

        @Override
        public void event(Maps.Event event) {
            if (closed) return;
            int p = partitions.partitionOf(event.key());
            parts[p].told = true;
            if (event.newValue() == null) {
                sink.removed(p, event.key());
            } else {
                sink.entry(p, event.key(), event.newValue());
            }
        }

        @Override
        public void stated(int p, byte[] key, byte[] value) {
            if (closed) return;
            parts[p].told = true;
            if (value == null) {
                sink.unreadable(p, key);
            } else {
                sink.entry(p, key, value);
            }
        }

        @Override
        public void lost(int p, long count) {
            restart(p);
        }

        @Override
        public void reset(int p, long epoch) {
            restart(p);
        }

        /** Starts a new pass: all that is held of the partition is in doubt. */
        private void restart(int p) {
            if (closed) return;
            Part part = parts[p];
            synchronized (this) {
                part.request++; // the end of an earlier one is not heeded
                part.after = null;
                part.wanted = true;
                part.checked = false;
                part.notBefore = Math.max(part.notBefore, part.passAt);
                answered(part);
                if (part.loaded) {
                    part.loaded = false;
                    remaining++;
                }
            }
            if (part.told) {
                part.told = false;
                sink.stale(p);
            }
            ask();
        }

        @Override
        public void loaded(int p, byte[] last, long request) {
            Part part = parts[p];
            int left;
            synchronized (this) {
                if (closed || request != part.request || part.loaded) return;
                answered(part);
                part.after = last;
                part.wanted = last != null;
                part.loaded = last == null;
                if (part.loaded) remaining--;
                left = remaining;
            }
            if (last == null) {
                part.told = true;
                sink.loaded(p, left);
            }
            ask();
        }

        @Override
        public synchronized boolean awaits(int p, long request) {
            return !closed && request == parts[p].request && !parts[p].loaded;
        }

        @Override
        public void stopped() {
            if (closed) return;
            closed = true;
            follows.remove(this);
            sink.end(new LegioException("Legio node is stopped"));
        }

        // the requests

        /** Caller holds {@code this}. The partition waits for no request any more. */
        private void answered(Part part) {
            Call call = part.call;
            if (call == null) return;
            part.call = null;
            if (--call.open == 0) calls.remove(call.member.uuid(), call);
        }

        /** Sends a request to each primary that has none, for the partitions that wait. */
        private void ask() {
            if (closed) return;
            Map<String, Call> toSend = new LinkedHashMap<>();
            synchronized (this) {
                long now = clock.nanos();
                long next = Long.MAX_VALUE;
                boolean serving = membership.joined() && maps.quorums().refusal(map, true) == null;
                PartitionTable table = partitions.table();
                for (int p = 0; p < parts.length; p++) {
                    Part part = parts[p];
                    if (!part.wanted) continue;
                    Member primary = serving ? table.primary(p) : null;
                    if (primary == null) part.notBefore = Math.max(part.notBefore, now + RETRY.toNanos());
                    if (part.notBefore > now) {
                        next = Math.min(next, part.notBefore);
                        continue;
                    }
                    Call call = toSend.get(primary.uuid());
                    if (call == null) {
                        if (calls.containsKey(primary.uuid())) continue; // its answer calls this again
                        call = new Call(primary);
                        toSend.put(primary.uuid(), call);
                    }
                    if (part.after == null) part.passAt = now + PASS_INTERVAL.toNanos();
                    part.wanted = false;
                    part.call = call;
                    part.asked = primary.uuid();
                    call.open++;
                    call.starts.add(new Start(p, ++part.request, part.after));
                }
                calls.putAll(toSend);
                if (next < wakeAt) {
                    wakeAt = next;
                    long at = next;
                    scheduler.schedule(Duration.ofNanos(next - now), () -> wake(at));
                }
            }
            for (Call call : toSend.values()) {
                Load load = new Load(subscription.id(), map, call.starts);
                if (call.member.uuid().equals(membership.self().uuid())) {
                    scheduler.execute("map-follow", () -> answer(call, handle(load)));
                } else {
                    messenger
                            .request(call.member.address(), load)
                            .whenComplete((answer, error) -> answer(call, answer));
                }
            }
        }

        private void wake(long at) {
            synchronized (this) {
                if (wakeAt == at) wakeAt = Long.MAX_VALUE;
            }
            ask();
        }

        /** Reads what a primary did; {@code answer} is anything else than a {@link LoadAnswer} when it did not answer. */
        private void answer(Call call, Message answer) {
            synchronized (this) {
                List<Integer> refused;
                if (answer instanceof LoadAnswer done) {
                    refused = done.refused();
                    failures = refused.size() == call.starts.size() ? failures + 1 : 0;
                    again(call, done.later(), 0);
                } else {
                    refused = call.starts.stream().map(Start::partition).toList();
                    failures++;
                }
                long delay = Math.min(LONGEST_RETRY.toNanos(), RETRY.toNanos() << Math.clamp(failures - 1L, 0, 10));
                again(call, refused, clock.nanos() + delay);
            }
            ask();
        }

        /** Caller holds {@code this}. Asks again for those of {@code list} that still wait for this call. */
        private void again(Call call, List<Integer> list, long notBefore) {
            for (int p : list) {
                Part part = parts[p];
                if (part.call != call) continue; // its pass ended meanwhile
                answered(part);
                part.wanted = true;
                part.notBefore = Math.max(part.notBefore, notBefore);
            }
        }

        void check() {
            MapEvents.Following current = subscription;
            if (current == null || closed) return;
            boolean refused = maps.quorums().refusal(map, true) != null;
            PartitionTable table = partitions.table();
            for (int p = 0; p < parts.length; p++) {
                Member primary = refused ? null : table.primary(p);
                synchronized (this) {
                    if (!parts[p].loaded || parts[p].checked) continue;
                    if (primary != null && primary.uuid().equals(parts[p].asked)) continue;
                    parts[p].checked = true;
                }
                current.doubt(p);
            }
        }

        @Override
        public void close() {
            closed = true;
            follows.remove(this);
            MapEvents.Following current = subscription;
            if (current != null) current.close();
        }
    }

    /** Where a subscriber stands with one partition. */
    private static final class Part {
        /** Something was told to the sink since it was last told the partition is stale; only read in its calls. */
        boolean told;

        // guarded by the follow
        /** The latest request, or a later number when its answer is of no use any more. */
        long request;
        /** The entries of this pass were stated up to this key. */
        byte[] after;
        /** A request is to be sent, not before {@link #notBefore}. */
        boolean wanted;

        long notBefore = Long.MIN_VALUE;
        /** Before when no other pass starts. */
        long passAt = Long.MIN_VALUE;

        Call call;
        /** The primary of the latest request. */
        String asked;

        boolean loaded;
        /** {@link Follow#check} put it in doubt, and the sink was not told yet. */
        boolean checked;
    }

    // --- primary ----------------------------------------------------------------------------------

    /** States the entries asked for, as far as one answer goes. */
    LoadAnswer handle(Load load) {
        List<Integer> later = new ArrayList<>();
        List<Integer> refused = new ArrayList<>();
        Work work = new Work(clock.nanos() + config.callTimeout().toNanos() / MapService.BATCH_SHARE);
        boolean unserved = maps.quorums().refusal(load.map(), true) != null;
        for (Start start : load.starts()) {
            if (unserved) {
                refused.add(start.partition());
            } else if (work.over()) {
                later.add(start.partition());
            } else if (!state(load, start, work)) {
                refused.add(start.partition());
            }
        }
        return new LoadAnswer(later, refused);
    }

    /** What was done for one request. */
    private final class Work {
        final long stopAt;
        int stated;
        long read;

        Work(long stopAt) {
            this.stopAt = stopAt;
        }

        boolean over() {
            return stated >= ENTRIES || read >= REQUEST_BYTES || read > 0 && clock.nanos() > stopAt;
        }
    }

    /** States the entries of one partition, then where it stopped; false when this member cannot. */
    private boolean state(Load load, Start start, Work work) {
        int p = start.partition();
        String map = load.map();
        if (!membership.joined() || !partitions.isPrimary(p)) return false;
        byte[] after = start.after();
        while (true) {
            List<byte[]> keys = maps.keysAfter(map, p, after, null, KEYS);
            if (keys == null) return false;
            boolean end = keys.size() < KEYS;
            int read = 0;
            while (true) {
                int from = read;
                List<byte[]> some = keys.subList(0, Math.min(keys.size(), from + PIECE));
                int next = partitions.withLock(p, () -> {
                    if (!events.loads(load.id(), p)) return -1;
                    MapService.Piece piece = maps.readPiece(map, p, some, from, LOCKED_BYTES);
                    if (piece == null) return -1;
                    work.stated += events.state(load.id(), p, piece.entries());
                    for (Maps.KeyValue entry : piece.entries()) {
                        work.read += entry.key().length + entry.value().length;
                    }
                    boolean last = end && piece.next() == keys.size();
                    if (last) maps.keysRead(map, p);
                    if (last || work.over()) {
                        events.loaded(load.id(), p, last ? null : keys.get(piece.next() - 1), start.request());
                        return Integer.MAX_VALUE;
                    }
                    return piece.next();
                });
                if (next < 0) return false;
                if (next == Integer.MAX_VALUE) return true;
                read = next;
                if (read == keys.size()) break;
            }
            after = keys.getLast();
        }
    }
}
