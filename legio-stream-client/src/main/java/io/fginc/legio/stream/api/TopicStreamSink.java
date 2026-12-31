package io.fginc.legio.stream.api;

import io.fginc.legio.LegioNode;
import io.fginc.legio.ReliableTopic;
import io.fginc.legio.TaskContext;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

/**
 * Publishes each element of a stream to a {@link ReliableTopic}.
 *
 * <pre>{@code
 * alerts.to(TopicStreamSink.of("alerts", 10_000));
 * }</pre>
 *
 * <p><b>At least once.</b> A topic has no transaction: the writer publishes its elements by batches
 * of {@value #BATCH}, in one operation on the topic's primary each ({@link ReliableTopic#publishAll}),
 * and publishes what it holds at each checkpoint ({@code prepare}; every second without
 * checkpoints), so an element is visible to the topic's readers at the latest then. {@code commit}
 * has nothing to do. When the stream restarts from a checkpoint, the elements written after that
 * checkpoint are published again: a reader may see some messages twice, never miss one. Give the
 * messages an id when the readers must drop the repeats.
 *
 * <p>{@code capacity} must be the topic's own, as on {@link LegioNode#topic}: the topic keeps its last
 * {@code capacity} messages only, and a publisher never waits for slow readers.
 *
 * @param topic    the topic's name
 * @param capacity the topic's capacity, as given to {@link LegioNode#topic}
 * @param <E>      type of the messages
 */
public record TopicStreamSink<E>(String topic, int capacity) implements StreamSink<E> {

    /** Elements a writer publishes in one operation. */
    static final int BATCH = 256;

    /// Selects the destination topic and its positive message capacity.
    ///
    /// @param topic the topic's name
    /// @param capacity the topic's capacity, as given to [LegioNode#topic]
    public TopicStreamSink {
        Objects.requireNonNull(topic, "topic");
        if (capacity <= 0) {
            throw new IllegalArgumentException("capacity must be positive");
        }
    }

    /// Publishes to topic `topic`, of capacity `capacity`.
    ///
    /// @param <E> topic message type
    /// @param topic name of the shared replay log
    /// @param capacity positive maximum number of retained messages
    /// @return a stream destination publishing to the named topic
    public static <E> TopicStreamSink<E> of(String topic, int capacity) {
        return new TopicStreamSink<>(topic, capacity);
    }

    @Override
    public boolean supportsSavepointReplay() {
        return true;
    }

    @Override
    public Writer<E> open(int subtask, int parallelism, TaskContext task) {
        ReliableTopic<E> log = task.legio().memberTopic(topic, capacity);
        return new Writer<>() {
            private final List<E> batch = new ArrayList<>();

            @Override
            public void write(E element) {
                batch.add(Objects.requireNonNull(element, "element"));
                if (batch.size() >= BATCH) {
                    publish();
                }
            }

            @Override
            public byte[] prepare(long checkpoint) {
                publish();
                return new byte[0];
            }

            private void publish() {
                if (!batch.isEmpty()) {
                    log.publishAll(batch);
                    batch.clear();
                }
            }

            @Override
            public void commit(long checkpoint, byte[] prepared) {}
        };
    }

    @Override
    public String describe() {
        return "topic '" + topic + "'";
    }
}
