package io.fginc.legio.stream.api;

import io.fginc.legio.LegioNode;
import io.fginc.legio.MemberContext;
import io.fginc.legio.ReliableTopic;
import io.fginc.legio.TaskContext;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.List;
import java.util.Objects;

/**
 * Reads a {@link ReliableTopic} as a stream: every message published to the topic, in the order of
 * its sequence numbers.
 *
 * <pre>{@code
 * Streams.on(legio)
 *         .from(TopicStreamSource.<Order>of("orders", 10_000), WatermarkStrategy.none())
 *         .map(...)
 * }</pre>
 *
 * <p><b>Position.</b> The topic is one log, so the source has one split, read by one subtask. Its
 * position is the sequence of the next message to read: a restarted stream reads on from the last
 * kept position, neither losing nor repeating a message, as long as the topic still retains it.
 * The source does not use the topic's subscriber cursors and moves none.
 *
 * <p><b>Where it starts.</b> A stream that never read the topic starts at its oldest retained
 * message, or, with {@link #fromNewest()}, at the next one published after the job started: the
 * sequence is read when the job lists its splits and kept with the job, so a restart before the
 * first checkpoint starts there again instead of skipping what was published meanwhile.
 *
 * <p><b>Pitfall: capacity.</b> The topic keeps its last {@code capacity} messages only. When the
 * stream falls behind by more than that (stopped for a while, or slower than the publishers), the
 * messages it missed are gone: the reader skips to the oldest retained one and logs a warning with
 * the number lost. Size the topic for the longest outage to ride out. {@code capacity} must be the
 * topic's own, as on {@link LegioNode#topic}.
 *
 * <p><b>Pitfall: a topic created again.</b> A topic destroyed and created again is another log. A
 * kept position of the former one is taken as such: the reader logs a warning and reads the new topic
 * from its oldest message.
 *
 * <p><b>Cost.</b> The topic is one replicated map entry. Each poll is one operation on its primary
 * ({@link ReliableTopic#read}), which sends back only the messages not read yet (at most
 * {@value #BATCH}); an idle reader asks again every 20 milliseconds until a message comes or the
 * poll's wait is over. Publishing still rewrites the whole entry on the primary and its backups.
 *
 * @param topic      the topic's name
 * @param capacity   the topic's capacity, as given to {@link LegioNode#topic}
 * @param newest     whether a stream that never read the topic skips the messages already there
 * @param <E>        type of the messages
 */
public record TopicStreamSource<E>(String topic, int capacity, boolean newest)
        implements StreamSource<E, TopicStreamSource.Log> {

    /** How long an idle reader waits before reading the topic again. */
    static final Duration RECHECK = Duration.ofMillis(20);

    /** At most this many messages per poll. */
    static final int BATCH = 1024;

    private static final System.Logger LOG = System.getLogger(TopicStreamSource.class.getName());

    /// Selects the source topic and its positive message capacity.
    ///
    /// @param topic the topic's name
    /// @param capacity the topic's capacity, as given to [LegioNode#topic]
    /// @param newest whether a stream that never read the topic skips the messages already there
    public TopicStreamSource {
        Objects.requireNonNull(topic, "topic");
        if (capacity <= 0) {
            throw new IllegalArgumentException("capacity must be positive");
        }
    }

    /// The messages of topic `topic`, of capacity `capacity`, from the oldest retained.
    ///
    /// @param <E> topic message type
    /// @param topic name of the shared replay log
    /// @param capacity positive maximum number of retained messages
    /// @return a stream source reading the named topic
    public static <E> TopicStreamSource<E> of(String topic, int capacity) {
        return new TopicStreamSource<>(topic, capacity, false);
    }

    /// {@return the same source, starting at the next message published when it never read the topic}
    public TopicStreamSource<E> fromNewest() {
        return new TopicStreamSource<>(topic, capacity, true);
    }

    /**
     * The topic, whole: the source's only split.
     *
     * @param topic the topic's name
     * @param from  the sequence a stream that never read the topic starts at; {@link #OLDEST} for
     *              the oldest message retained when it opens
     */
    public record Log(String topic, long from) implements StreamSource.Split {

        /** {@link #from} of a split that starts at the oldest retained message. */
        public static final long OLDEST = -1;

        @Override
        public String id() {
            return topic;
        }
    }

    /// The only split; with [#fromNewest()], it starts at the topic's next sequence now.
    ///
    /// @param task facilities of the member discovering the source
    /// @return the input splits for the topic reader
    @Override
    public List<Log> splits(TaskContext task) {
        if (!newest) {
            return List.of(new Log(topic, Log.OLDEST));
        }
        long next = task.legio()
                .<E>memberTopic(topic, capacity)
                .read(Long.MAX_VALUE, 0)
                .next();
        return List.of(new Log(topic, next));
    }

    @Override
    public Reader<E> open(Log split, byte[] position, TaskContext task) {
        return open(split, position, task, false);
    }

    @Override
    public Reader<E> openFromSavepoint(Log split, byte[] position, TaskContext task) {
        return open(split, position, task, true);
    }

    private Reader<E> open(Log split, byte[] position, TaskContext task, boolean strict) {
        LegioNode legio = task.legio();
        ReliableTopic<E> log = legio.memberTopic(split.topic(), capacity);
        long next;
        if (position != null) {
            next = ByteBuffer.wrap(position).getLong();
        } else if (split.from() != Log.OLDEST) {
            next = split.from();
        } else {
            next = log.read(Long.MAX_VALUE, 0).oldest();
        }
        return new TopicReader<>(split.topic(), log, MemberContext.of(legio), next, strict);
    }

    @Override
    public String describe() {
        return "topic '" + topic + "'";
    }

    /** Reads the topic from a sequence on. */
    private static final class TopicReader<E> implements Reader<E> {
        private final String name;
        private final ReliableTopic<E> log;
        private final MemberContext node;
        private long next;
        private final boolean strict;

        TopicReader(String name, ReliableTopic<E> log, MemberContext node, long next, boolean strict) {
            this.strict = strict;
            this.name = name;
            this.log = log;
            this.node = node;
            this.next = next;
        }

        @Override
        public boolean poll(Duration maxWait, Emitter<E> out) throws InterruptedException {
            long deadline = node.clock().nanos() + maxWait.toNanos();
            while (true) {
                ReliableTopic.Batch<E> batch = log.read(next, BATCH);
                if (strict && (next < batch.start() || next < batch.oldest() || next > batch.next()))
                    throw new IllegalStateException("Topic position no longer available for replay: " + next);
                if (batch.next() < next) {
                    // The topic was destroyed and created again since the position was kept.
                    LOG.log(
                            System.Logger.Level.WARNING,
                            "Topic ''{0}'' ends at sequence {1}, before the position {2} of the stream:"
                                    + " it was created again; reading it from its oldest message, {3}",
                            name,
                            batch.next(),
                            next,
                            batch.oldest());
                    next = batch.oldest();
                    continue;
                }
                if (next < batch.start()) {
                    LOG.log(
                            System.Logger.Level.WARNING,
                            "Topic ''{0}'' was destroyed after the position of the stream; reading it from its"
                                    + " oldest message, {1}",
                            name,
                            batch.first());
                    next = batch.first();
                }
                if (batch.first() > next) {
                    LOG.log(
                            System.Logger.Level.WARNING,
                            "Topic ''{0}'': {1} messages were overwritten before the stream read them,"
                                    + " reading on from sequence {2}",
                            name,
                            batch.first() - next,
                            batch.first());
                    next = batch.first();
                }
                for (E message : batch.messages()) {
                    out.emit(message);
                    next++;
                }
                if (!batch.messages().isEmpty()) {
                    return true;
                }
                long left = deadline - node.clock().nanos();
                if (left <= 0) {
                    return true;
                }
                node.scheduler().sleep(Duration.ofNanos(Math.min(left, RECHECK.toNanos())));
            }
        }

        @Override
        public byte[] position() {
            return ByteBuffer.allocate(Long.BYTES).putLong(next).array();
        }
    }
}
