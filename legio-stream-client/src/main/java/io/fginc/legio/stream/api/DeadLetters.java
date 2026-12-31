package io.fginc.legio.stream.api;

import io.fginc.legio.LegioNode;
import io.fginc.legio.ReliableTopic;
import io.fginc.legio.TaskContext;
import io.fginc.legio.api.TextEntries;
import io.fginc.legio.stream.api.EventSchema.Event;
import java.io.Serializable;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.List;

/// A dedicated reliable topic for rejected stream inputs. Reads and bounded replays never
/// acknowledge a subscriber or silently advance an expired cursor.
/// @param topic name reserved by the application for these rejections
/// @param capacity maximum retained rejections
/// @param <T> original payload type
public record DeadLetters<T>(String topic, int capacity) implements Serializable {
    /// Validates the topic and capacity.
    public DeadLetters {
        TextEntries.mapName(topic);
        if (capacity < 1) throw new IllegalArgumentException("Expected positive topic capacity");
    }

    /// Rejected input and diagnostic, without an exception stack.
    /// @param event input as received
    /// @param targetVersion schema that rejected it
    /// @param reason diagnostic code
    /// @param <T> original payload type
    public record Failure<T>(Event<T> event, int targetVersion, String reason) implements Serializable {}

    ReliableTopic<Failure<T>> log(LegioNode node) {
        return node.memberTopic(topic, capacity);
    }

    /// Reads a page starting at the exact sequence. The tail is exclusive.
    /// @param node member reading the topic
    /// @param offset first sequence to read
    /// @param limit maximum records, zero for bounds alone
    /// @return retained records and sequence bounds
    /// @throws IllegalStateException if the position has expired or moved beyond the log
    public ReliableTopic.Batch<Failure<T>> read(LegioNode node, long offset, int limit) {
        return checked(log(node), offset, limit);
    }

    private static <T> ReliableTopic.Batch<Failure<T>> checked(ReliableTopic<Failure<T>> log, long offset, int limit) {
        var batch = log.read(offset, limit);
        if (offset < batch.start() || offset > batch.next())
            throw new IllegalStateException("Dead-letter log changed at " + offset);
        if (offset < batch.oldest())
            throw new IllegalStateException("Expired dead-letter position " + offset + ", oldest " + batch.oldest());
        return batch;
    }

    /// @param node member inspecting the log
    /// @param offset next unread sequence
    /// @return unread records, before filtering by event time
    public long lag(LegioNode node, long offset) {
        return read(node, offset, 0).next() - offset;
    }

    /// Freezes the current tail so that new rejections cannot feed the same replay forever.
    /// Reads in topic order and filters every event by its original time, even out of order.
    /// @param node member inspecting the log
    /// @param offset first sequence to consider
    /// @param from inclusive event time in epoch milliseconds
    /// @param until exclusive event time in epoch milliseconds
    /// @return finite source of the original events, with their timestamps
    public StreamSource<Event<T>, Range> replay(LegioNode node, long offset, long from, long until) {
        if (from >= until) throw new IllegalArgumentException("Empty replay time interval");
        return new Replay<>(this, new Range(topic, offset, read(node, offset, 0).next(), from, until));
    }

    /// A replay split, kept with the job.
    /// @param topic name of the log
    /// @param offset first sequence
    /// @param end exclusive tail observed before starting
    /// @param from inclusive event time
    /// @param until exclusive event time
    public record Range(String topic, long offset, long end, long from, long until) implements StreamSource.Split {
        @Override
        public String id() {
            return topic;
        }
    }

    private record Replay<T>(DeadLetters<T> errors, Range range) implements StreamSource<Event<T>, Range> {
        @Override
        public List<Range> splits(TaskContext task) {
            return List.of(range);
        }

        @Override
        public Reader<Event<T>> open(Range split, byte[] position, TaskContext task) {
            if (!split.equals(range) || (position != null && position.length != Long.BYTES))
                throw new IllegalArgumentException("Invalid replay split or position");
            long first = position == null
                    ? split.offset()
                    : ByteBuffer.wrap(position).getLong();
            if (first < split.offset() || first > split.end())
                throw new IllegalArgumentException("Position outside the replay");
            var log = errors.log(task.legio());
            return new Reader<>() {
                long next = first;

                @Override
                public boolean poll(Duration wait, Emitter<Event<T>> out) {
                    if (next == split.end()) return false;
                    var batch = checked(log, next, (int) Math.min(256, split.end() - next));
                    if (batch.next() < split.end() || batch.messages().isEmpty())
                        throw new IllegalStateException("Missing dead letters before " + split.end());
                    for (var failure : batch.messages()) {
                        Event<T> event = failure.event();
                        if (event.time() >= split.from() && event.time() < split.until()) out.emit(event, event.time());
                        next++;
                    }
                    return next < split.end();
                }

                @Override
                public byte[] position() {
                    return ByteBuffer.allocate(Long.BYTES).putLong(next).array();
                }
            };
        }
    }
}
