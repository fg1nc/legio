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
import java.io.Serializable;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.function.Consumer;

/// A snapshot and its subsequent map changes, in partition order. Run one [#capture] per
/// map, independently of the readers. The capture writes a bounded reliable topic per partition.
/// Checkpoints and named subscribers resume by sequence, never by member or primary epoch.
/// An expired offset fails closed. A reset requires rebuilding that partition from the following
/// upserts. The collector is asynchronous and must be restarted explicitly after member loss.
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

    /// Stable source split. The log identity distinguishes a recovered position from one
    /// belonging to an entirely new cluster.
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

    private record Owner(String member, long generation, UUID token) {}

    private record Offset(UUID log, long next) {}

    private record Cursor(String map, int partition, String subscriber) {}

    private String key(int p) {
        return p + "/" + map;
    }

    private ReliableTopic<Change<K, V>> topic(LegioNode node, UUID log) {
        return node.memberTopic(PREFIX + log, capacity);
    }

    /// Starts capturing the map. All data members must have the stream client and collections
    /// modules. A live capture is exclusive in a connected cluster.
    /// @param node member that owns the registration
    /// @return capture to keep open even when subscribers disconnect
    public Capture capture(LegioNode node) {
        var owners = node.<String, Owner>memberMap(PREFIX + "owners");
        String member = node.localMember().uuid();
        var me = new Owner(member, node.memberGenerations().get(member), UUID.randomUUID());
        var previous = owners.putIfAbsent(map, me);
        if (previous != null
                && (Objects.equals(node.memberGenerations().get(previous.member()), previous.generation())
                        || !owners.replace(map, previous, me)))
            throw new IllegalStateException("Map already captured: " + map);
        var collector = new Collector(node, owners, me);
        try {
            var registration = node.<K, V>memberMap(map).follow((key, value) -> true, collector);
            collector.attach(registration);
            return collector;
        } catch (RuntimeException failure) {
            collector.finish(failure);
            throw failure;
        }
    }

    private final class Collector implements MapFollower<K, V>, Capture {
        private final LegioNode node;
        private final LegioMap<String, Owner> owners;
        private final Owner owner;
        private final LegioMap<String, Offset> images;
        private final Map<Integer, ReliableTopic<Change<K, V>>> logs = new HashMap<>();
        private final CompletableFuture<Void> loaded = new CompletableFuture<>();
        private final CompletableFuture<Void> ended = new CompletableFuture<>();
        private Registration registration;
        private boolean stopped;

        Collector(LegioNode node, LegioMap<String, Owner> owners, Owner owner) {
            this.node = node;
            this.owners = owners;
            this.owner = owner;
            images = node.memberMap(PREFIX + "images");
        }

        synchronized void attach(Registration next) {
            if (stopped) next.close();
            else registration = next;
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
            stopped = true;
            try {
                if (registration != null) registration.close();
                owners.remove(map, owner);
            } catch (RuntimeException release) {
                if (failure == null) failure = release;
                else failure.addSuppressed(release);
            }
            loaded.completeExceptionally(failure == null ? new IllegalStateException("Capture closed") : failure);
            if (failure == null) ended.complete(null);
            else ended.completeExceptionally(failure);
        }

        // follow() delivers state and concurrent mutations through the same ordered queue.
        // Fail closed on publication errors: continuing would silently skip this record.
        private synchronized void record(int p, Kind kind, K k, V v) {
            if (stopped) return;
            try {
                var log = logs.get(p);
                if (log == null || kind == Kind.RESET) {
                    var previous = images.get(key(p));
                    var id = previous == null ? UUID.randomUUID() : previous.log();
                    if (log == null) log = topic(node, id);
                    long first = log.publish(new Change<>(p, previous == null ? Kind.BEGIN : Kind.RESET, null, null));
                    images.put(key(p), new Offset(id, first));
                    logs.put(p, log);
                }
                if (kind != Kind.RESET) log.publish(new Change<>(p, kind, k, v));
            } catch (RuntimeException failure) {
                finish(failure);
            }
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
            record(p, Kind.READY, null, null);
            if (remaining == 0) loaded.complete(null);
        }
    }

    private Partition partition(LegioNode node, int number) {
        Objects.checkIndex(number, MemberContext.of(node).partitionCount());
        var image = node.<String, Offset>memberMap(PREFIX + "images").get(key(number));
        if (image == null) throw new IllegalStateException("No captured snapshot for " + key(number));
        return new Partition(map, number, image.log(), image.next());
    }

    private static <K, V> List<Change<K, V>> read(ReliableTopic<Change<K, V>> log, long next, int max) {
        var batch = log.read(next, max);
        if (next < batch.start() || next > batch.next())
            throw new IllegalStateException("CDC log discontinuity at " + next);
        if (next < batch.oldest())
            throw new IllegalStateException("Expired CDC position " + next + ", oldest " + batch.oldest());
        return batch.messages();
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

    /// Inspects the replicated position without creating or advancing a cursor.
    /// @param node consumer member
    /// @param name subscriber name
    /// @param number logical partition
    /// @return current bounds
    public Progress progress(LegioNode node, String name, int number) {
        if (name.isBlank()) throw new IllegalArgumentException("Expected a subscriber name");
        var split = partition(node, number);
        var saved = node.<Cursor, Offset>memberMap(PREFIX + "cursors").get(new Cursor(map, number, name));
        if (saved != null && !saved.log().equals(split.log())) throw new IllegalStateException("CDC log changed");
        var bounds = topic(node, split.log()).read(0, 0);
        return new Progress(saved == null ? split.first() : saved.next(), bounds.oldest(), bounds.next());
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
    /// @param node consumer member
    /// @param name subscriber name
    /// @param number logical partition
    /// @param limit maximum records to process
    /// @param consumer receives control markers and data
    /// @return records processed
    public int consume(LegioNode node, String name, int number, int limit, Consumer<? super Change<K, V>> consumer) {
        Objects.requireNonNull(consumer);
        if (name.isBlank() || limit <= 0) throw new IllegalArgumentException("Expected a name and a positive limit");
        var split = partition(node, number);
        var cursors = node.<Cursor, Offset>memberMap(PREFIX + "cursors");
        var cursor = new Cursor(map, number, name);
        var before = cursors.get(cursor);
        if (before == null) {
            var start = new Offset(split.log(), split.first());
            var previous = cursors.putIfAbsent(cursor, start);
            before = previous == null ? start : previous;
        }
        if (!before.log().equals(split.log())) throw new IllegalStateException("CDC log changed");
        var batch = read(topic(node, split.log()), before.next(), limit);
        batch.forEach(consumer);
        if (!batch.isEmpty()
                && !cursors.replace(cursor, before, new Offset(before.log(), before.next() + batch.size())))
            throw new IllegalStateException("Concurrent CDC consumer");
        return batch.size();
    }

    @Override
    public List<Partition> splits(TaskContext task) {
        var node = task.legio();
        int count = MemberContext.of(node).partitionCount();
        var result = new ArrayList<Partition>(count);
        for (int p = 0; p < count; p++) result.add(partition(node, p));
        return List.copyOf(result);
    }

    @Override
    public Reader<Change<K, V>> open(Partition split, byte[] position, TaskContext task) {
        var node = task.legio();
        if (!map.equals(split.map()) || !partition(node, split.number()).log().equals(split.log()))
            throw new IllegalStateException("CDC split no longer exists");
        var log = topic(node, split.log());
        var member = MemberContext.of(node);
        long first = split.first();
        if (position != null) {
            var saved = ByteBuffer.wrap(position);
            if (position.length != 24
                    || !split.log().equals(new UUID(saved.getLong(), saved.getLong()))
                    || (first = saved.getLong()) < 0) throw new IllegalArgumentException("Invalid CDC position");
        }
        long start = first;
        return new Reader<>() {
            long next = start;

            @Override
            public boolean poll(Duration wait, Emitter<Change<K, V>> out) throws InterruptedException {
                long deadline = member.clock().nanos() + wait.toNanos();
                while (true) {
                    var changes = read(log, next, 256);
                    for (var change : changes) {
                        out.emit(change);
                        next++;
                    }
                    long left = deadline - member.clock().nanos();
                    if (!changes.isEmpty() || left <= 0) return true;
                    member.scheduler().sleep(Duration.ofNanos(Math.min(left, 20_000_000)));
                }
            }

            @Override
            public byte[] position() {
                return ByteBuffer.allocate(24)
                        .putLong(split.log().getMostSignificantBits())
                        .putLong(split.log().getLeastSignificantBits())
                        .putLong(next)
                        .array();
            }
        };
    }
}
