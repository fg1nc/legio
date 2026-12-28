package io.fginc.legio.stream.kafka;

import java.io.Serializable;

/**
 * One record read from Kafka by a {@link KafkaStreamSource}. It travels between the members of the
 * cluster with the stream's serializer: its key and value must be serializable too, as the
 * deserializers give them ({@code String} by default).
 *
 * @param topic     the topic it was read from
 * @param partition the partition it was read from
 * @param offset    its offset in the partition
 * @param timestamp its Kafka timestamp, in milliseconds since the epoch: the event time it is emitted with
 * @param key       its key, possibly {@code null}
 * @param value     its value, possibly {@code null}
 * @param <K>       type of the keys
 * @param <V>       type of the values
 */
public record KafkaRecord<K, V>(String topic, int partition, long offset, long timestamp, K key, V value)
        implements Serializable {}
