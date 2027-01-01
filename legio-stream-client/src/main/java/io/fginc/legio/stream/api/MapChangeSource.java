package io.fginc.legio.stream.api;

import io.fginc.legio.LegioConfig;
import io.fginc.legio.LegioMap;
import io.fginc.legio.LegioNode;
import io.fginc.legio.MemberContext;
import io.fginc.legio.ReliableTopic;
import io.fginc.legio.TaskContext;
import io.fginc.legio.api.LegioException;
import io.fginc.legio.api.MapFollower;
import io.fginc.legio.api.Registration;
import io.fginc.legio.api.TextEntries;
import io.fginc.legio.spi.ServiceScheduler;
import java.io.Serializable;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.function.Consumer;

/// A snapshot and its subsequent map changes, in partition order. Run one [#capture] or several
/// [#autoCapture] candidates per map. The capture writes a bounded reliable topic per partition.
/// Checkpoints and named subscribers resume by sequence, never by member or primary epoch. A
/// position also names the image that it follows: when the log was lost and started again, it goes
/// on with the RESET of the latest image, whatever the length of the new log. An expired offset does
/// the same once a newer image is published, and fails closed until then. A reset requires rebuilding
/// that partition from the following upserts. The collector publishes asynchronously, independently
/// of the readers.
///
/// @param map application map
/// @param capacity retained records per partition including control records
/// @param <K> key type
/// @param <V> value type
public record MapChangeSource<K, V>(String map, int capacity)
        implements StreamSource<MapChangeSource.Change<K, V>, MapChangeSource.Partition> {
    private static final String PREFIX = LegioConfig.RESERVED_MAP_PREFIX + ".cdc.";

    /// Rejects reserved maps and logs too small for the initial markers.
    public MapChangeSource {
        TextEntries.mapName(map);
        if (capacity < 2) throw new IllegalArgumentException("Expected capacity >= 2");
    }

    /// The first two markers start a fresh image. RESET explicitly indicates possible lost
    /// history (new primary, clear, loss, capture restart). READY completes the current image.
    public enum Kind {
        /// Initial load.
        BEGIN,
        /// Discard this partition and rebuild it.
        RESET,
        /// Insert or replace, also during a snapshot.
        UPSERT,
        /// Remove if present.
        DELETE,
        /// All entries in this partition have been stated.
        READY
    }

    /// One ordered update or control marker. Apply UPSERT and DELETE idempotently.
    /// @param partition logical map partition
    /// @param kind operation
    /// @param key null for control records
    /// @param value present only for UPSERT
    /// @param <K> map key type
    /// @param <V> map value type
    public record Change<K, V>(int partition, Kind kind, K key, V value) implements Serializable {}

    /// Stable source split. It names the log that `first` belongs to: a split opened after the loss or
    /// the replacement of that log starts at the latest image.
    /// @param map source map
    /// @param number partition number
    /// @param log unique identity of the log
    /// @param first snapshot boundary at discovery
    public record Partition(String map, int number, UUID log, long first) implements Split {
        @Override
        public String id() {
            return map + "/" + number;
        }
    }

    /// Closing stops capture but retains the logs and subscriber offsets.
    public interface Capture extends Registration {
        /// Completes after every partition's initial READY. A later reset is an in-band event.
        /// @return initial load completion
        CompletionStage<Void> ready();
        /// Completes on close, exceptionally on capture failure.
        /// @return lifetime of this registration
        CompletionStage<Void> completion();
    }

    /// One local candidate for automatic capture. A standby never follows the map.
    /// [#ready()] completes on this candidate's first full image, possibly after a takeover.
    /// Subsequent rebuilds are signalled in the log by RESET and READY. Closing while an
    /// acquisition is in flight defers cleanup until it returns. Await [#completion()] before
    /// starting a manual capture on the same map.
    public interface Candidate extends Capture {
        /// {@return whether this candidate is currently collecting, including during initial load}
        boolean active();
    }

    /// Enrol this data member as a candidate. Call on each participating member with the same
    /// capacity. A candidate waits for a majority and may replace the owner only after its
    /// process leaves the membership view. Closing the active candidate allows another one
    /// to take over. Close all registrations to stop capture.
    ///
    /// The membership majority is a safeguard for connected clusters, not a consensus lease.
    /// Changes during an outage can be coalesced. The replacement republishes the current image
    /// behind RESET in each existing log, preserving offsets and retention bounds.
    /// A capture whose log was lost states every partition again behind RESET.
    /// A capture that fails on a cluster access is tried again after 250 ms, then after a pause that
    /// doubles up to one minute, since each attempt writes a full image in the bounded logs.
    /// @param node running data member
    /// @return local registration, initially waiting for election
    public Candidate autoCapture(LegioNode node) {
        if (node.localMember().lite()) throw new IllegalArgumentException("Automatic capture needs a data member");
        if (!node.isReady()) throw new IllegalStateException("Start automatic capture after joining the cluster");
        var candidate = new Standby(node);
        candidate.start();
        return candidate;
    }

    private record Owner(String member, long generation, UUID token) {}

    /** A position: the next record to read in a log, and the image whose records precede it. */
    private record Offset(UUID log, UUID image, long next) {}

    /** A record of a log: a change, and the image that it starts or follows. */
    private record Entry<K, V>(UUID image, Change<K, V> change) {
        boolean starts() {
            return change.kind() == Kind.BEGIN || change.kind() == Kind.RESET;
        }

        Offset next(Offset at) {
            return new Offset(at.log(), starts() ? image : at.image(), at.next() + 1);
        }
    }

    private record Cursor(String map, int partition, String subscriber) {}

    private String key(int p) {
        return p + "/" + map;
    }

    private ReliableTopic<Entry<K, V>> topic(LegioNode node, UUID log) {
        return node.memberTopic(PREFIX + log, capacity);
    }

    /// Starts capturing the map. All data members must have the stream client and collections
    /// modules. A live capture is exclusive in a connected cluster.
    /// @param node member that owns the registration
    /// @return capture to keep open even when subscribers disconnect
    public Capture capture(LegioNode node) {
        var owners = node.<String, Owner>memberMap(PREFIX + "owners");
        var me = owner(node);
        if (!claim(node, owners, me)) throw new IllegalStateException("Map already captured: " + map);
        return follow(node, owners, me, null);
    }

    private Owner owner(LegioNode node) {
        String member = node.localMember().uuid();
        return new Owner(member, node.memberGenerations().get(member), UUID.randomUUID());
    }

    // The same token also resolves an uncertain acquisition on a later pass. A suspicion
    // alone does not remove a member from memberGenerations().
    private boolean claim(LegioNode node, LegioMap<String, Owner> owners, Owner me) {
        var previous = owners.get(map);
        if (previous == null) return owners.putIfAbsent(map, me) == null;
        if (me.equals(previous)) return true;
        return !Objects.equals(node.memberGenerations().get(previous.member()), previous.generation())
                && owners.replace(map, previous, me);
    }

    private Collector follow(LegioNode node, LegioMap<String, Owner> owners, Owner me, Standby candidate) {
        var collector = new Collector(node, owners, me, candidate);
        try {
            collector.follow();
            return collector;
        } catch (RuntimeException failure) {
            collector.finish(failure);
            throw failure;
        }
    }

    private static final Duration FIRST_PAUSE = Duration.ofMillis(250);
    private static final Duration LONGEST_PAUSE = Duration.ofMinutes(1);

    private final class Standby implements Candidate {
        private final LegioNode node;
        private final MemberContext context;
        private final LegioMap<String, Owner> owners;
        private final Owner me;
        private final CompletableFuture<Void> loaded = new CompletableFuture<>();
        private final CompletableFuture<Void> ended = new CompletableFuture<>();
        private volatile boolean closed;
        private boolean checking;
        private RuntimeException failure;
        private volatile Collector current;
        private volatile ServiceScheduler.Cancellable monitor;
        /** The last collector that ended on a refusal, until check() has taken it into account. */
        private volatile Collector failed;

        private Duration pause = Duration.ZERO;
        private long pausedAt;

        Standby(LegioNode node) {
            this.node = node;
            context = MemberContext.of(node);
            owners = node.memberMap(PREFIX + "owners");
            me = owner(node);
        }

        void start() {
            monitor = context.scheduler().repeat(Duration.ofMillis(250), this::check);
            if (closed) monitor.cancel();
        }

        @Override
        public boolean active() {
            var collector = current;
            return !closed && collector != null && !collector.stopped && node.isReady();
        }

        @Override
        public CompletionStage<Void> ready() {
            return loaded.minimalCompletionStage();
        }

        @Override
        public CompletionStage<Void> completion() {
            return ended.minimalCompletionStage();
        }

        boolean permitted() {
            if (closed || !node.isReady() || !context.side().allowed() || !me.equals(owners.get(map))) return false;
            // A remote ownership read may have blocked across a membership change.
            context.watchSide();
            return !closed && context.side().allowed();
        }

        // Scheduler repetitions do not overlap. On a partition change, discard the follower
        // before trying again: it cannot resume a partially published queue.
        private void check() {
            synchronized (this) {
                if (closed) return;
                checking = true;
            }
            try {
                context.watchSide();
                if (!node.isReady() || !context.side().allowed()) {
                    stopFollower();
                    return;
                }
                if (active()) {
                    if (!me.equals(owners.get(map))) stopFollower();
                    return;
                }
                if (paused()) return;
                if (node.inMaintenance() || !claim(node, owners, me)) return;
                if (!closed) {
                    var next = follow(node, owners, me, this);
                    current = next;
                    next.loaded.thenRun(() -> loaded.complete(null));
                }
            } catch (LegioException unavailable) {
                stopFollower();
            } catch (RuntimeException failure) {
                finish(failure);
            } finally {
                // Release once, after any in-flight claim or follower start, even on a concurrent close.
                boolean closing;
                synchronized (this) {
                    checking = false;
                    closing = closed;
                }
                if (closing) release();
            }
        }

        // Each attempt overwrites part of the bounded logs with a full image. The pause starts over
        // after a collector that lasted: its failure is a new one.
        private boolean paused() {
            long now = context.clock().nanos();
            var last = failed;
            if (last != null) {
                failed = null;
                boolean lasted = now - last.started > LONGEST_PAUSE.toNanos();
                var doubled = pause.multipliedBy(2);
                pause = lasted || doubled.compareTo(FIRST_PAUSE) < 0
                        ? FIRST_PAUSE
                        : doubled.compareTo(LONGEST_PAUSE) > 0 ? LONGEST_PAUSE : doubled;
                pausedAt = now;
            }
            return now - pausedAt < pause.toNanos();
        }

        private void stopFollower() {
            var old = current;
            current = null;
            if (old != null) old.close();
        }

        @Override
        public void close() {
            finish(null);
        }

        private void finish(RuntimeException failure) {
            synchronized (this) {
                if (closed) return;
                closed = true;
                this.failure = failure;
                if (monitor != null) monitor.cancel();
                if (checking) return;
            }
            release();
        }

        private void release() {
            stopFollower();
            try {
                if (context.isRunning()) owners.remove(map, me);
            } catch (RuntimeException lost) {
                if (failure == null) failure = lost;
                else failure.addSuppressed(lost);
            }
            loaded.completeExceptionally(failure == null ? new IllegalStateException("Candidate closed") : failure);
            if (failure == null) ended.complete(null);
            else ended.completeExceptionally(failure);
        }
    }

    private final class Collector implements MapFollower<K, V>, Capture {
        private final LegioNode node;
        private final LegioMap<String, Owner> owners;
        private final Owner owner;
        private final LegioMap<String, Offset> images;
        private final Map<Integer, Log<Entry<K, V>>> logs = new HashMap<>();
        private final long started;
        private final CompletableFuture<Void> loaded = new CompletableFuture<>();
        private final CompletableFuture<Void> ended = new CompletableFuture<>();
        private Registration registration;
        private volatile boolean stopped;
        private final Standby candidate;

        /** A partition's log, by its identity, its current image, and the sequence of its next record. */
        private record Log<T>(UUID id, ReliableTopic<T> topic, UUID image, long next) {}

        Collector(LegioNode node, LegioMap<String, Owner> owners, Owner owner, Standby candidate) {
            this.candidate = candidate;
            this.node = node;
            this.owners = owners;
            this.owner = owner;
            images = node.memberMap(PREFIX + "images");
            started = MemberContext.of(node).clock().nanos();
        }

        // Each partition starts a new image. Under the lock, so that no call comes before the registration
        // is known.
        synchronized void follow() {
            logs.clear();
            if (registration != null) registration.close();
            registration = node.<K, V>memberMap(map).follow((key, value) -> true, this);
        }

        @Override
        public CompletionStage<Void> ready() {
            return loaded.minimalCompletionStage();
        }

        @Override
        public CompletionStage<Void> completion() {
            return ended.minimalCompletionStage();
        }

        @Override
        public void close() {
            finish(null);
        }

        @Override
        public void onEnd(LegioException failure) {
            finish(failure);
        }

        @Override
        public void onUnreadable(int p) {
            finish(new IllegalStateException("Unreadable CDC entry in " + p));
        }

        synchronized void finish(RuntimeException failure) {
            if (stopped) return;
            // Before stopped, so that the candidate never sees the end without its cause.
            if (candidate != null && failure instanceof LegioException) candidate.failed = this;
            stopped = true;
            try {
                if (registration != null) registration.close();
                if (candidate == null) owners.remove(map, owner);
            } catch (RuntimeException release) {
                if (failure == null) failure = release;
                else failure.addSuppressed(release);
            }
            loaded.completeExceptionally(failure == null ? new IllegalStateException("Capture closed") : failure);
            if (failure == null) ended.complete(null);
            else ended.completeExceptionally(failure);
            if (candidate != null
                    && failure != null
                    && (!(failure instanceof LegioException) || !candidate.context.isRunning())) {
                candidate.finish(failure);
            }
        }

        // follow() delivers state and concurrent mutations through the same ordered queue.
        // Fail closed on publication errors: continuing would silently skip this record.
        // A sequence already given means that the log lost records: only the map can state them again.
        // Returns whether the record follows the others of its image.
        private synchronized boolean record(int p, Kind kind, K k, V v) {
            if (stopped) return false;
            try {
                if (candidate != null && !candidate.permitted()) {
                    finish(null);
                    return false;
                }
                var log = logs.get(p);
                if (log == null || kind == Kind.RESET) log = startImage(p, log);
                if (kind != Kind.RESET) {
                    long sequence = log.topic().publish(new Entry<>(log.image(), new Change<>(p, kind, k, v)));
                    if (sequence < log.next()) {
                        follow();
                        return false;
                    }
                    log = new Log<>(log.id(), log.topic(), log.image(), sequence + 1);
                }
                logs.put(p, log);
                return true;
            } catch (RuntimeException failure) {
                finish(failure);
                return false;
            }
        }

        // The published boundary always names the log that holds it. Without a boundary, the current log
        // goes on and keeps its subscribers. Another boundary, left by the other side of a merge, wins:
        // it is the one that subscribers read. The log may have lost its records: the identity of the
        // image tells the positions on them from those on the new ones.
        private Log<Entry<K, V>> startImage(int p, Log<Entry<K, V>> current) {
            var stored = images.get(key(p));
            var id = stored != null ? stored.log() : current != null ? current.id() : UUID.randomUUID();
            var topic = current != null && id.equals(current.id()) ? current.topic() : topic(node, id);
            var kind = stored == null && current == null ? Kind.BEGIN : Kind.RESET;
            var image = UUID.randomUUID();
            long first = topic.publish(new Entry<>(image, new Change<>(p, kind, null, null)));
            images.put(key(p), new Offset(id, image, first));
            return new Log<>(id, topic, image, first + 1);
        }

        @Override
        public void onEntry(int p, K k, V v) {
            record(p, Kind.UPSERT, k, v);
        }

        @Override
        public void onRemoved(int p, K k) {
            record(p, Kind.DELETE, k, null);
        }

        @Override
        public void onStale(int p) {
            if (p >= 0) record(p, Kind.RESET, null, null);
            else for (int known : List.copyOf(logs.keySet())) record(known, Kind.RESET, null, null);
        }

        @Override
        public void onLoaded(int p, int remaining) {
            if (record(p, Kind.READY, null, null) && remaining == 0) loaded.complete(null);
        }
    }

    private Offset image(LegioNode node, int number) {
        Objects.checkIndex(number, MemberContext.of(node).partitionCount());
        var image = node.<String, Offset>memberMap(PREFIX + "images").get(key(number));
        if (image == null) throw new IllegalStateException("No captured snapshot for " + key(number));
        return image;
    }

    /** Where a reader at {@code at} goes on: there, or at the latest image if its next record is gone. */
    private static <K, V> Offset resume(ReliableTopic<Entry<K, V>> log, Offset at, Offset image) {
        if (at.image().equals(image.image())) return at;
        return at.log().equals(image.log()) && continues(log, at) ? at : image;
    }

    // Another life of the log can hold a record at the same sequence. The position belongs to this one if
    // the record before it, or the next one, is of its image, or if an image starts there.
    private static <K, V> boolean continues(ReliableTopic<Entry<K, V>> log, Offset at) {
        var batch = log.read(Math.max(0, at.next() - 1), 2);
        long sequence = batch.first();
        for (var entry : batch.messages()) {
            if (sequence > at.next()) return false;
            if (entry.image().equals(at.image()) || sequence == at.next() && entry.starts()) return true;
            sequence++;
        }
        return false;
    }

    private static <K, V> List<Entry<K, V>> read(ReliableTopic<Entry<K, V>> log, long next, int max) {
        var batch = log.read(next, max);
        if (next < batch.start() || next > batch.next())
            throw new IllegalStateException("CDC log discontinuity at " + next);
        if (next < batch.oldest())
            throw new IllegalStateException("Expired CDC position " + next + ", oldest " + batch.oldest());
        return batch.messages();
    }

    // The log can start again between the look at the boundary and this read: the records are then those of
    // another image, past its start. Two captures can also mix their records for a moment, in an unchanged
    // image. Only the boundary tells them apart.
    private boolean outdated(
            List<Entry<K, V>> entries, Offset at, int number, Offset image, LegioMap<String, Offset> images) {
        if (entries.isEmpty()) return false;
        var first = entries.getFirst();
        return !first.starts() && !first.image().equals(at.image()) && !Objects.equals(image, images.get(key(number)));
    }

    // To a reader sent to an image that it did not choose, the first image of a log is a reset.
    private static <K, V> Change<K, V> change(Entry<K, V> entry, boolean moved) {
        var change = entry.change();
        return moved && change.kind() == Kind.BEGIN ? new Change<>(change.partition(), Kind.RESET, null, null) : change;
    }

    /// The consumer's next offset and current retention bounds, in records including markers.
    /// @param next next record to consume
    /// @param oldest first retained position
    /// @param end next publication position
    public record Progress(long next, long oldest, long end) {
        /// {@return whether the cursor can still be read}
        public boolean available() {
            return next >= oldest && next <= end;
        }
    }

    /// Inspects where the subscriber's next call starts, without creating or advancing a cursor.
    /// @param node consumer member
    /// @param name subscriber name
    /// @param number logical partition
    /// @return current bounds
    public Progress progress(LegioNode node, String name, int number) {
        if (name.isBlank()) throw new IllegalArgumentException("Expected a subscriber name");
        var image = image(node, number);
        var saved = node.<Cursor, Offset>memberMap(PREFIX + "cursors").get(new Cursor(map, number, name));
        var log = topic(node, image.log());
        long next = (saved == null ? image : resume(log, saved, image)).next();
        var bounds = log.read(0, 0);
        return new Progress(next, bounds.oldest(), bounds.next());
    }

    /// Discards an inactive subscriber's offset. Its next call starts with the latest snapshot
    /// boundary. If the boundary has expired, restart the capture to publish a new image first.
    /// @param node consumer member
    /// @param name subscriber name
    /// @param number logical partition
    /// @return true if an offset was removed
    public boolean forget(LegioNode node, String name, int number) {
        Objects.checkIndex(number, MemberContext.of(node).partitionCount());
        if (name.isBlank()) throw new IllegalArgumentException("Expected a subscriber name");
        return node.<Cursor, Offset>memberMap(PREFIX + "cursors").remove(new Cursor(map, number, name)) != null;
    }

    /// Processes a batch and acknowledges it only after every callback returns. The name
    /// identifies a replicated cursor per partition. Give it one active consumer. An interrupted
    /// batch or a failed acknowledgement can cause redelivery. A new name starts with the latest image.
    /// Nothing is processed when a new image is published during the call: the next one reads it.
    /// @param node consumer member
    /// @param name subscriber name
    /// @param number logical partition
    /// @param limit maximum records to process
    /// @param consumer receives control markers and data
    /// @return records processed
    public int consume(LegioNode node, String name, int number, int limit, Consumer<? super Change<K, V>> consumer) {
        Objects.requireNonNull(consumer);
        if (name.isBlank() || limit <= 0) throw new IllegalArgumentException("Expected a name and a positive limit");
        var image = image(node, number);
        var cursors = node.<Cursor, Offset>memberMap(PREFIX + "cursors");
        var cursor = new Cursor(map, number, name);
        LegioMap<String, Offset> images = node.memberMap(PREFIX + "images");
        return deliver(images, cursors, cursor, cursors.get(cursor), image, topic(node, image.log()), limit, consumer);
    }

    private int deliver(
            LegioMap<String, Offset> images,
            LegioMap<Cursor, Offset> cursors,
            Cursor cursor,
            Offset before,
            Offset image,
            ReliableTopic<Entry<K, V>> log,
            int limit,
            Consumer<? super Change<K, V>> consumer) {
        if (before == null) {
            var previous = cursors.putIfAbsent(cursor, image);
            before = previous == null ? image : previous;
        }
        var at = resume(log, before, image);
        boolean moved = at != before;
        var batch = read(log, at.next(), limit);
        if (outdated(batch, at, cursor.partition(), image, images)) return 0;
        for (var entry : batch) {
            consumer.accept(change(entry, moved));
            at = entry.next(at);
        }
        if (!batch.isEmpty() && !cursors.replace(cursor, before, at))
            throw new IllegalStateException("Concurrent CDC consumer");
        return batch.size();
    }

    /// Creates a local reader for every partition. Keep it across polls on this member.
    /// @param node consumer member
    /// @param name subscriber name, shared with the single-partition consume method
    /// @return a single-threaded reader without background tasks or a close obligation
    public Subscriber subscriber(LegioNode node, String name) {
        if (name.isBlank()) throw new IllegalArgumentException("Expected a subscriber name");
        return new Subscriber(node, name);
    }

    /// Reads the two sets of metadata by member and reuses the topic handles. No offset or
    /// payload is cached between calls. Use one active consumer per name and partition.
    public final class Subscriber {
        private final LegioNode node;
        private final LegioMap<String, Offset> images;
        private final LegioMap<Cursor, Offset> cursors;
        private final Set<String> keys = new HashSet<>();
        private final Set<Cursor> subscriptions = new LinkedHashSet<>();

        private record Handle<T>(UUID id, ReliableTopic<T> log) {}

        private final Map<Integer, Handle<Entry<K, V>>> logs = new HashMap<>();

        private Subscriber(LegioNode node, String name) {
            this.node = node;
            images = node.memberMap(PREFIX + "images");
            cursors = node.memberMap(PREFIX + "cursors");
            int count = MemberContext.of(node).partitionCount();
            for (int p = 0; p < count; p++) {
                keys.add(key(p));
                var cursor = new Cursor(map, p, name);
                subscriptions.add(cursor);
            }
        }

        /// Makes one pass in partition order. A successful partition is acknowledged before
        /// starting the next. If a callback fails, its partition batch may be redelivered.
        /// @param limit positive maximum number of records per partition
        /// @param consumer processes each record, including control markers
        /// @return total records processed in this pass
        public long poll(int limit, Consumer<? super Change<K, V>> consumer) {
            Objects.requireNonNull(consumer);
            if (limit <= 0) throw new IllegalArgumentException("Expected a positive limit");
            var boundaries = images.getAll(keys);
            var positions = cursors.getAll(subscriptions);
            long count = 0;
            for (var cursor : subscriptions) {
                int p = cursor.partition();
                var image = boundaries.get(key(p));
                if (image == null) throw new IllegalStateException("No captured snapshot for " + key(p));
                var handle = logs.get(p);
                if (handle == null || !image.log().equals(handle.id())) {
                    handle = new Handle<>(image.log(), topic(node, image.log()));
                    logs.put(p, handle);
                }
                count += deliver(images, cursors, cursor, positions.get(cursor), image, handle.log(), limit, consumer);
            }
            return count;
        }
    }

    @Override
    public List<Partition> splits(TaskContext task) {
        var node = task.legio();
        int count = MemberContext.of(node).partitionCount();
        var result = new ArrayList<Partition>(count);
        for (int p = 0; p < count; p++) {
            var image = image(node, p);
            result.add(new Partition(map, p, image.log(), image.next()));
        }
        return List.copyOf(result);
    }

    /** Stands for the image of a split never read: its first record starts one. */
    private static final UUID NO_IMAGE = new UUID(0, 0);

    private static final int POSITION_BYTES = 5 * Long.BYTES;

    @Override
    public Reader<Change<K, V>> open(Partition split, byte[] position, TaskContext task) {
        var node = task.legio();
        if (!map.equals(split.map())) throw new IllegalArgumentException("Not a split of " + map);
        Objects.checkIndex(split.number(), MemberContext.of(node).partitionCount());
        Offset start = position == null ? new Offset(split.log(), NO_IMAGE, split.first()) : decode(position);
        return new LogReader(node, split.number(), start);
    }

    private static byte[] encode(Offset at) {
        return ByteBuffer.allocate(POSITION_BYTES)
                .putLong(at.log().getMostSignificantBits())
                .putLong(at.log().getLeastSignificantBits())
                .putLong(at.image().getMostSignificantBits())
                .putLong(at.image().getLeastSignificantBits())
                .putLong(at.next())
                .array();
    }

    private static Offset decode(byte[] position) {
        if (position.length != POSITION_BYTES) throw new IllegalArgumentException("Invalid CDC position");
        var in = ByteBuffer.wrap(position);
        var at = new Offset(new UUID(in.getLong(), in.getLong()), new UUID(in.getLong(), in.getLong()), in.getLong());
        if (at.next() < 0) throw new IllegalArgumentException("Invalid CDC position");
        return at;
    }

    /** Reads one partition for a stream, whose checkpoints keep the position. */
    private final class LogReader implements Reader<Change<K, V>> {
        private final MemberContext member;
        private final LegioNode node;
        private final LegioMap<String, Offset> images;
        private final int number;
        private Offset at;
        private UUID opened;
        private ReliableTopic<Entry<K, V>> log;

        LogReader(LegioNode node, int number, Offset start) {
            this.node = node;
            member = MemberContext.of(node);
            images = node.memberMap(PREFIX + "images");
            this.number = number;
            at = start;
        }

        // Without a published boundary, the log goes on.
        @Override
        public boolean poll(Duration wait, Emitter<Change<K, V>> out) throws InterruptedException {
            long deadline = member.clock().nanos() + wait.toNanos();
            var image = images.get(key(number));
            var current = image == null ? at : image;
            if (!current.log().equals(opened)) {
                log = topic(node, current.log());
                opened = current.log();
            }
            var from = resume(log, at, current);
            boolean moved = from != at;
            while (true) {
                var entries = read(log, from.next(), 256);
                if (outdated(entries, from, number, image, images)) return true;
                for (var entry : entries) {
                    out.emit(change(entry, moved));
                    from = entry.next(from);
                    at = from;
                }
                long left = deadline - member.clock().nanos();
                if (!entries.isEmpty() || left <= 0) return true;
                member.scheduler().sleep(Duration.ofNanos(Math.min(left, 20_000_000)));
            }
        }

        @Override
        public byte[] position() {
            return encode(at);
        }
    }
}
