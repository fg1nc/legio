package io.fginc.legio.stream.kafka;

import io.fginc.legio.TaskContext;
import io.fginc.legio.spi.ServiceDirectory.Capability;
import io.fginc.legio.stream.api.StreamSource;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import org.apache.kafka.clients.consumer.CloseOptions;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.PartitionInfo;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Reads Kafka topics as a stream of {@link KafkaRecord}s, each emitted with its Kafka timestamp as
 * event time.
 *
 * <pre>{@code
 * Streams.on(legio)
 *         .from(KafkaStreamSource.<String, String>of("broker:9092", "orders").group("legio-orders"),
 *                 WatermarkStrategy.none())
 *         .map(record -> record.value())
 * }</pre>
 *
 * <p><b>Splits and positions.</b> Each partition of the topics is a split, read by one subtask with
 * its own consumer, assigned to the partition (no consumer group rebalancing). A split's position is
 * the offset of the next record to read: a restarted stream reads on from the offsets of its last
 * checkpoint, neither losing nor repeating a record. The partitions are listed when the stream
 * starts: partitions added later are read once it restarts.
 *
 * <p><b>Where it starts.</b> A partition never read starts at the offset its consumer group
 * committed, when {@link #group} is set and the group has one; else at its oldest record, or at its
 * end with {@link #fromLatest()}. A kept offset that Kafka no longer retains (older than the
 * partition's oldest record, or past its end when the topic was created again) is not trusted: the
 * reader logs a warning that says how many records were lost, and reads the partition from its
 * oldest record.
 *
 * <p><b>Consumer group.</b> With {@link #group}, each reader commits the offsets of every
 * <em>complete</em> checkpoint to the group, for monitoring (lag) and for a later stream with no
 * checkpoint to start from; the stream itself restarts from its own checkpoints. Without checkpoints,
 * no offset is committed. A commit does not wait for Kafka, and one that fails is logged: the stream
 * goes on, and the next complete checkpoint commits again.
 *
 * <p><b>Settings.</b> Every consumer setting can be given with {@link #property}; keys and values are
 * read as {@code String}s unless {@code key.deserializer} or {@code value.deserializer} say
 * otherwise, and must then be {@link java.io.Serializable}. {@code enable.auto.commit} is always
 * {@code false}.
 *
 * @param properties    the consumer settings, {@code bootstrap.servers} included
 * @param topics        the topics to read
 * @param latest        whether a partition never read starts at its end rather than its oldest record
 * @param commitOffsets whether complete checkpoints commit their offsets to the consumer group
 * @param <K>           type of the keys
 * @param <V>           type of the values
 */
public record KafkaStreamSource<K, V>(
        Map<String, String> properties, List<String> topics, boolean latest, boolean commitOffsets)
        implements StreamSource<KafkaRecord<K, V>, KafkaStreamSource.Partition> {

    /** How long the source waits for Kafka to answer a metadata or offset request. */
    static final Duration REQUEST_TIMEOUT = Duration.ofSeconds(30);

    private static final Logger LOG = LoggerFactory.getLogger(KafkaStreamSource.class);

    /// Copies the consumer settings and subscribed topics. At least one topic is required.
    ///
    /// @param properties the consumer settings, `bootstrap.servers` included
    /// @param topics the topics to read
    /// @param latest whether a partition never read starts at its end rather than its oldest record
    /// @param commitOffsets whether complete checkpoints commit their offsets to the consumer group
    public KafkaStreamSource {
        properties = Map.copyOf(properties);
        topics = List.copyOf(topics);
        if (topics.isEmpty()) {
            throw new IllegalArgumentException("no topic to read");
        }
        if (!properties.containsKey(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG)) {
            throw new IllegalArgumentException("bootstrap.servers is not set");
        }
        if (commitOffsets && !properties.containsKey(ConsumerConfig.GROUP_ID_CONFIG)) {
            throw new IllegalArgumentException("committing offsets needs a group.id");
        }
    }

    /// Client properties may contain credentials, including in custom settings.
    ///
    /// @return a source description that omits client credentials
    @Override
    public String toString() {
        return "KafkaStreamSource[topics=" + topics + "]";
    }

    /// The records of `topics`, from the brokers `bootstrapServers`, from the oldest.
    ///
    /// @param <K> type of the decoded Kafka key
    /// @param <V> type of the decoded Kafka value
    /// @param bootstrapServers comma-separated Kafka bootstrap broker addresses
    /// @param topics one or more Kafka topic names to consume
    /// @return a source starting at the oldest available offsets
    public static <K, V> KafkaStreamSource<K, V> of(String bootstrapServers, String... topics) {
        return new KafkaStreamSource<>(
                Map.of(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers), Arrays.asList(topics), false, false);
    }

    /// The same source, with consumer setting `name` set to `value`.
    ///
    /// @param name Kafka client configuration key
    /// @param value Kafka client configuration value
    /// @return a copy using the supplied client property
    public KafkaStreamSource<K, V> property(String name, String value) {
        Map<String, String> more = new LinkedHashMap<>(properties);
        more.put(Objects.requireNonNull(name, "name"), Objects.requireNonNull(value, "value"));
        return new KafkaStreamSource<>(more, topics, latest, commitOffsets);
    }

    /// The same source, in consumer group `groupId`: it starts from the group's offsets where the stream
    /// has none, and commits the offsets of each complete checkpoint to the group.
    ///
    /// @param groupId consumer group whose committed offsets provide fallback starting positions
    /// @return a source that commits offsets to the selected group on complete checkpoints
    public KafkaStreamSource<K, V> group(String groupId) {
        Map<String, String> more = new LinkedHashMap<>(properties);
        more.put(ConsumerConfig.GROUP_ID_CONFIG, Objects.requireNonNull(groupId, "groupId"));
        return new KafkaStreamSource<>(more, topics, latest, true);
    }

    /// {@return the same source, a partition never read starting at its end}
    public KafkaStreamSource<K, V> fromLatest() {
        return new KafkaStreamSource<>(properties, topics, true, commitOffsets);
    }

    /** One partition of a topic. */
    public record Partition(String topic, int partition) implements StreamSource.Split {
        @Override
        public String id() {
            return topic + "-" + partition;
        }

        TopicPartition kafka() {
            return new TopicPartition(topic, partition);
        }
    }

    @Override
    public List<Partition> splits(TaskContext task) {
        List<Partition> splits = new ArrayList<>();
        try (KafkaConsumer<K, V> consumer = new KafkaConsumer<>(settings())) {
            for (String topic : topics) {
                List<PartitionInfo> partitions = consumer.partitionsFor(topic, REQUEST_TIMEOUT);
                if (partitions == null || partitions.isEmpty()) {
                    throw new IllegalStateException("Kafka topic '" + topic + "' has no partition: does it exist?");
                }
                partitions.stream()
                        .map(p -> new Partition(topic, p.partition()))
                        .sorted((a, b) -> Integer.compare(a.partition(), b.partition()))
                        .forEach(splits::add);
            }
        }
        return splits;
    }

    @Override
    public Reader<KafkaRecord<K, V>> open(Partition split, byte[] position, TaskContext task) {
        TopicPartition partition = split.kafka();
        KafkaConsumer<K, V> consumer = new KafkaConsumer<>(settings());
        try {
            consumer.assign(List.of(partition));
            if (position != null) {
                seekKept(consumer, partition, ByteBuffer.wrap(position).getLong());
            } else {
                OffsetAndMetadata committed = commitOffsets
                        ? consumer.committed(Set.of(partition), REQUEST_TIMEOUT).get(partition)
                        : null;
                if (committed != null) {
                    consumer.seek(partition, committed.offset());
                } else if (latest) {
                    consumer.seekToEnd(List.of(partition));
                } else {
                    consumer.seekToBeginning(List.of(partition));
                }
            }
            long next = consumer.position(partition, REQUEST_TIMEOUT);
            LOG.debug("Reading from offset {} on {}", next, task.member());
            return new PartitionReader<>(consumer, partition, next, commitOffsets);
        } catch (RuntimeException e) {
            consumer.close(CloseOptions.timeout(Duration.ZERO));
            throw e;
        }
    }

    /** Seeks {@code kept}, unless Kafka no longer has it: then the oldest record, with a warning. */
    private static void seekKept(KafkaConsumer<?, ?> consumer, TopicPartition partition, long kept) {
        long oldest =
                consumer.beginningOffsets(List.of(partition), REQUEST_TIMEOUT).get(partition);
        long end = consumer.endOffsets(List.of(partition), REQUEST_TIMEOUT).get(partition);
        if (kept < oldest) {
            LOG.warn(
                    "Offset {} of {} is no longer retained by Kafka: {} records were lost, reading on from offset {}",
                    kept,
                    partition,
                    oldest - kept,
                    oldest);
            consumer.seek(partition, oldest);
        } else if (kept > end) {
            LOG.warn(
                    "Offset {} of {} is past its end, {}: the topic was created again; reading it from offset {}",
                    kept,
                    partition,
                    end,
                    oldest);
            consumer.seek(partition, oldest);
        } else {
            consumer.seek(partition, kept);
        }
    }

    @Override
    public Set<Capability> requirements() {
        return Set.of(KafkaConnector.KAFKA);
    }

    @Override
    public String describe() {
        return "kafka " + topics;
    }

    /** The consumer settings: the given ones, String deserializers by default, no auto commit. */
    Map<String, Object> settings() {
        Map<String, Object> settings = new HashMap<>();
        settings.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        settings.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        settings.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        settings.putAll(properties);
        settings.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
        return settings;
    }

    /** Reads one partition with its own consumer. */
    private static final class PartitionReader<K, V> implements Reader<KafkaRecord<K, V>> {
        private final KafkaConsumer<K, V> consumer;
        private final TopicPartition partition;
        private final boolean commitOffsets;
        private long next;

        PartitionReader(KafkaConsumer<K, V> consumer, TopicPartition partition, long next, boolean commitOffsets) {
            this.consumer = consumer;
            this.partition = partition;
            this.next = next;
            this.commitOffsets = commitOffsets;
        }

        @Override
        public boolean poll(Duration maxWait, Emitter<KafkaRecord<K, V>> out) {
            var records = consumer.poll(maxWait);
            for (ConsumerRecord<K, V> r : records.records(partition)) {
                out.emit(
                        new KafkaRecord<>(r.topic(), r.partition(), r.offset(), r.timestamp(), r.key(), r.value()),
                        r.timestamp());
                next = r.offset() + 1;
            }
            if (!records.isEmpty()) {
                // Past the transaction markers that follow the last record, if any.
                next = Math.max(next, consumer.position(partition, REQUEST_TIMEOUT));
            }
            return true;
        }

        @Override
        public byte[] position() {
            return ByteBuffer.allocate(Long.BYTES).putLong(next).array();
        }

        @Override
        public void committed(byte[] position) {
            if (commitOffsets) {
                long offset = ByteBuffer.wrap(position).getLong();
                // For the group's monitoring only: the stream restarts from its own checkpoints.
                consumer.commitAsync(Map.of(partition, new OffsetAndMetadata(offset)), (offsets, failure) -> {
                    if (failure != null) {
                        LOG.warn(
                                "Offset {} of {} not committed to the consumer group: {}",
                                offset,
                                partition,
                                failure.toString());
                    }
                });
            }
        }

        @Override
        public void close() {
            consumer.close(CloseOptions.timeout(Duration.ofSeconds(5)));
        }
    }
}
