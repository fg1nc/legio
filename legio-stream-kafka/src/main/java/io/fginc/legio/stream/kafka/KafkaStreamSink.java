package io.fginc.legio.stream.kafka;

import io.fginc.legio.TaskContext;
import io.fginc.legio.spi.ServiceDirectory.Capability;
import io.fginc.legio.stream.api.DataStream;
import io.fginc.legio.stream.api.StreamSink;
import java.time.Duration;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Writes the elements of a stream to a Kafka topic, with an idempotent producer.
 *
 * <pre>{@code
 * alerts.to(KafkaStreamSink.<Alert>of("broker:9092", "alerts").keyedBy(Alert::account));
 * }</pre>
 *
 * <p><b>At least once.</b> Each element is sent as it is written; {@code prepare} waits until Kafka
 * has acknowledged everything sent ({@code acks=all}), and fails the subtask if a send failed, so
 * that a complete checkpoint never covers a lost record. The producer is idempotent: Kafka drops
 * the duplicates of its own retries. When the stream restarts from a checkpoint, though, the
 * records written after that checkpoint are sent again: a reader may see some twice, never miss one.
 * Kafka transactions would not help here: kafka-clients cannot finish, from a new producer, a
 * transaction prepared before a crash, so a checkpoint could not be committed after a restart.
 *
 * <p><b>Records.</b> The value of each record is {@code String.valueOf(element)} and its key
 * {@code null}, unless {@link #keyedBy} and {@link #values} say otherwise; keys and values are
 * written with {@code StringSerializer} unless {@code key.serializer} or {@code value.serializer}
 * are set with {@link #property}. Records with a key go to the partition of their key.
 *
 * @param properties the producer settings, {@code bootstrap.servers} included
 * @param topic      the topic written to
 * @param key        the key of each element's record
 * @param value      the value of each element's record
 * @param <T>        type of the elements
 */
public record KafkaStreamSink<T>(
        Map<String, String> properties,
        String topic,
        DataStream.Function<? super T, ?> key,
        DataStream.Function<? super T, ?> value)
        implements StreamSink<T> {

    private static final Logger LOG = LoggerFactory.getLogger(KafkaStreamSink.class);

    /// Copies producer settings and specifies how to extract a record key and value for the destination
    /// topic.
    ///
    /// @param properties the producer settings, `bootstrap.servers` included
    /// @param topic the topic written to
    /// @param key the key of each element's record
    /// @param value the value of each element's record
    public KafkaStreamSink {
        properties = Map.copyOf(properties);
        Objects.requireNonNull(topic, "topic");
        Objects.requireNonNull(key, "key");
        Objects.requireNonNull(value, "value");
        if (!properties.containsKey(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG)) {
            throw new IllegalArgumentException("bootstrap.servers is not set");
        }
    }

    /// Client properties may contain credentials, including in custom settings.
    ///
    /// @return a sink description that omits client credentials
    @Override
    public String toString() {
        return "KafkaStreamSink[topic=" + topic + "]";
    }

    /// Writes to `topic` on the brokers `bootstrapServers`: values as text, no key.
    ///
    /// @param <T> type of the input events
    /// @param bootstrapServers comma-separated Kafka bootstrap broker addresses
    /// @param topic destination topic for produced records
    /// @return a sink writing unkeyed text values
    public static <T> KafkaStreamSink<T> of(String bootstrapServers, String topic) {
        return new KafkaStreamSink<>(
                Map.of(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers),
                topic,
                element -> null,
                String::valueOf);
    }

    /// The same sink, with producer setting `name` set to `value`.
    ///
    /// @param name Kafka client configuration key
    /// @param value Kafka client configuration value
    /// @return a copy using the supplied client property
    public KafkaStreamSink<T> property(String name, String value) {
        Map<String, String> more = new LinkedHashMap<>(properties);
        more.put(Objects.requireNonNull(name, "name"), Objects.requireNonNull(value, "value"));
        return new KafkaStreamSink<>(more, topic, key, this.value);
    }

    /// The same sink, each record keyed by `key` of its element.
    ///
    /// @param key function extracting the Kafka record key
    /// @return a sink with the new key extractor
    public KafkaStreamSink<T> keyedBy(DataStream.Function<? super T, ?> key) {
        return new KafkaStreamSink<>(properties, topic, key, value);
    }

    /// The same sink, each record's value `value` of its element.
    ///
    /// @param value function extracting the Kafka record payload
    /// @return a sink with the new payload extractor
    public KafkaStreamSink<T> values(DataStream.Function<? super T, ?> value) {
        return new KafkaStreamSink<>(properties, topic, key, value);
    }

    @Override
    public Writer<T> open(int subtask, int parallelism, TaskContext task) {
        Map<String, Object> settings = new HashMap<>();
        settings.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        settings.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        settings.putAll(properties);
        settings.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, "true");
        settings.put(ProducerConfig.ACKS_CONFIG, "all");
        LOG.debug("Writing subtask {} of {} to Kafka on {}", subtask, parallelism, task.member());
        return new TopicWriter<>(new KafkaProducer<>(settings), topic, key, value);
    }

    @Override
    public Set<Capability> requirements() {
        return Set.of(KafkaConnector.KAFKA);
    }

    @Override
    public String describe() {
        return "kafka '" + topic + "'";
    }

    /** Sends the elements of one subtask. */
    private static final class TopicWriter<T> implements Writer<T> {
        private final KafkaProducer<Object, Object> producer;
        private final String topic;
        private final DataStream.Function<? super T, ?> key;
        private final DataStream.Function<? super T, ?> value;
        private final AtomicReference<Exception> failure = new AtomicReference<>();

        TopicWriter(
                KafkaProducer<Object, Object> producer,
                String topic,
                DataStream.Function<? super T, ?> key,
                DataStream.Function<? super T, ?> value) {
            this.producer = producer;
            this.topic = topic;
            this.key = key;
            this.value = value;
        }

        @Override
        public void write(T element) throws Exception {
            failed();
            producer.send(new ProducerRecord<>(topic, key.apply(element), value.apply(element)), (metadata, e) -> {
                if (e != null) {
                    failure.compareAndSet(null, e);
                }
            });
        }

        @Override
        public byte[] prepare(long checkpoint) throws Exception {
            producer.flush();
            failed();
            return new byte[0];
        }

        @Override
        public void commit(long checkpoint, byte[] prepared) {}

        private void failed() {
            Exception e = failure.get();
            if (e != null) {
                throw new IllegalStateException("Sending to Kafka topic '" + topic + "' failed: " + e.getMessage(), e);
            }
        }

        @Override
        public void close() {
            producer.close(Duration.ofSeconds(5));
        }
    }
}
