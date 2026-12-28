package io.fginc.legio.stream.kafka;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.LegioConfig;
import io.fginc.legio.LegioMap;
import io.fginc.legio.LegioNode;
import io.fginc.legio.Member;
import io.fginc.legio.TaskContext;
import io.fginc.legio.TestPorts;
import io.fginc.legio.spi.ServiceDirectory.Capability;
import io.fginc.legio.stream.api.StreamSink;
import io.fginc.legio.stream.api.StreamSource;
import io.fginc.legio.stream.api.Streams;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.admin.RecordsToDelete;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.apache.kafka.common.test.KafkaClusterTestKit;
import org.apache.kafka.common.test.TestKitNodes;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

/**
 * The Kafka source and sink driven directly through {@link StreamSource} and {@link StreamSink}, as
 * the stream runtime drives them, against an embedded Kafka broker (KRaft, one node).
 */
class KafkaConnectorsTest {

    private static final Duration WAIT = Duration.ofMillis(200);
    private static KafkaClusterTestKit kafka;
    private static String servers;
    private static LegioNode legio;

    private final String run = UUID.randomUUID().toString().substring(0, 8);

    @BeforeAll
    static void start() throws Exception {
        kafka = new KafkaClusterTestKit.Builder(new TestKitNodes.Builder()
                        .setCombined(true)
                        .setNumBrokerNodes(1)
                        .setNumControllerNodes(1)
                        // Under the build directory, kept: on Windows the broker's files stay locked a while.
                        .setBaseDirectory(Files.createDirectories(
                                Path.of("build", "kafka", UUID.randomUUID().toString())))
                        .build())
                .setDeleteOnClose(false)
                .setConfigProp("offsets.topic.replication.factor", "1")
                .setConfigProp("offsets.topic.num.partitions", "1")
                .setConfigProp("transaction.state.log.replication.factor", "1")
                .setConfigProp("transaction.state.log.min.isr", "1")
                .setConfigProp("group.initial.rebalance.delay.ms", "0")
                .build();
        kafka.format();
        kafka.startup();
        kafka.waitForReadyBrokers();
        servers = kafka.bootstrapServers();
        int port = TestPorts.one();
        legio = LegioNode.start(LegioConfig.builder()
                .clusterName("stream-kafka-" + UUID.randomUUID())
                .service(Streams.SERVICE)
                .bindAddress("127.0.0.1")
                .publicAddress("127.0.0.1")
                .persistIdentity(false)
                .port(port)
                .portAutoIncrement(false)
                .multicast(false)
                .banner(false)
                .build());
    }

    @Test
    void advertisesTheExactCapabilityRequiredByBothConnectors() {
        var required = Set.of(new Capability("stream.kafka", 1));
        assertEquals(required, KafkaStreamSource.of(servers, "orders").requirements());
        assertEquals(required, KafkaStreamSink.of(servers, "orders").requirements());
        var directory = legio.serviceDirectory();
        assertEquals(1, directory.targets(Streams.SERVICE, required).size());
        assertTrue(directory
                .targets(Streams.SERVICE, Set.of(new Capability("stream.kafka", 2)))
                .isEmpty());
    }

    @AfterAll
    static void stop() throws Exception {
        if (legio != null) {
            legio.close();
        }
        if (kafka != null) {
            kafka.close();
        }
    }

    @Test
    void lz4RecordsRoundTripThroughTheBroker() throws Exception {
        compressedRoundTrip("lz4");
    }

    @Test
    void snappyRecordsRoundTripThroughTheBroker() throws Exception {
        compressedRoundTrip("snappy");
    }

    private void compressedRoundTrip(String codec) throws Exception {
        String topic = topic(1);
        var sink = KafkaStreamSink.<String>of(servers, topic).property(ProducerConfig.COMPRESSION_TYPE_CONFIG, codec);
        String payload = codec.repeat(8192);
        try (var writer = sink.open(0, 1, task())) {
            writer.write(payload);
            byte[] prepared = writer.prepare(1);
            writer.commit(1, prepared);
        }
        assertEquals(
                List.of(payload),
                consume(topic, 1).stream().map(ConsumerRecord::value).toList());
    }

    @Test
    void descriptionsOmitConnectionDetails() {
        String secret = "exampleSecret";
        var source = KafkaStreamSource.of("localhost:9092", "orders").property("sasl.jaas.config", secret);
        var sink = KafkaStreamSink.of("localhost:9092", "orders").property("custom.credentials", secret);
        assertFalse(source.toString().contains(secret));
        assertFalse(sink.toString().contains(secret));
        assertTrue(source.toString().contains("orders"));
        assertTrue(sink.toString().contains("orders"));
        assertEquals(secret, source.properties().get("sasl.jaas.config"));
        assertEquals(secret, sink.properties().get("custom.credentials"));
    }

    @Test
    void eachPartitionIsASplitReadFromItsOldestRecordWithItsTimestamp() throws Exception {
        String topic = topic(3);
        produce(topic, 30);
        KafkaStreamSource<String, String> source = KafkaStreamSource.of(servers, topic);

        List<KafkaStreamSource.Partition> splits = source.splits(task());
        assertEquals(List.of(topic + "-0", topic + "-1", topic + "-2"), ids(splits));
        List<KafkaRecord<String, String>> read = new ArrayList<>();
        List<Long> times = new ArrayList<>();
        for (var split : splits) {
            try (var reader = source.open(split, null, task())) {
                List<KafkaRecord<String, String>> mine = drain(reader, 10, times);
                mine.forEach(r -> assertEquals(split.partition(), r.partition()));
                assertEquals(10, offset(reader.position()));
                read.addAll(mine);
            }
        }
        assertEquals(30, read.size());
        assertEquals(30, read.stream().map(KafkaRecord::value).distinct().count());
        assertEquals(read.stream().map(KafkaRecord::timestamp).toList(), times, "emitted at their Kafka time");
    }

    @Test
    void aReaderReopenedAtItsPositionNeitherLosesNorRepeats() throws Exception {
        String topic = topic(1);
        produce(topic, 20);
        KafkaStreamSource<String, String> source =
                KafkaStreamSource.<String, String>of(servers, topic).property("max.poll.records", "5");
        var split = source.splits(task()).get(0);

        List<String> read = new ArrayList<>();
        byte[] kept;
        try (var reader = source.open(split, null, task())) {
            List<KafkaRecord<String, String>> first = new ArrayList<>();
            while (first.isEmpty()) {
                reader.poll(WAIT, emitter(first, new ArrayList<>()));
            }
            first.forEach(r -> read.add(r.value()));
            kept = reader.position();
            drain(reader, 20 - first.size(), new ArrayList<>()); // read on, lost with the member
        }
        produce(topic, 5, 20);
        try (var reader = source.open(split, kept, task())) {
            long from = offset(kept);
            drain(reader, (int) (25 - from), new ArrayList<>()).forEach(r -> read.add(r.value()));
        }
        List<String> expected = new ArrayList<>();
        for (int i = 0; i < 25; i++) {
            expected.add("v" + i);
        }
        assertEquals(expected, read);
    }

    @Test
    void aGroupGetsTheOffsetsOfCompleteCheckpointsAndStartsFromThem() throws Exception {
        String topic = topic(1);
        produce(topic, 10);
        String group = "group-" + run;
        KafkaStreamSource<String, String> source =
                KafkaStreamSource.<String, String>of(servers, topic).group(group);
        var split = source.splits(task()).get(0);

        try (var reader = source.open(split, null, task())) {
            drain(reader, 10, new ArrayList<>());
            reader.committed(ByteBuffer.allocate(8).putLong(6).array());
        }
        try (var reader = source.open(split, null, task())) {
            assertEquals(6, offset(reader.position()), "the group's offset");
            List<String> rest = drain(reader, 4, new ArrayList<>()).stream()
                    .map(KafkaRecord::value)
                    .toList();
            assertEquals(List.of("v6", "v7", "v8", "v9"), rest);
        }
    }

    @Test
    void aKeptOffsetNoLongerRetainedReadsOnFromTheOldestRecord() throws Exception {
        String topic = topic(1);
        produce(topic, 10);
        try (Admin admin = Admin.create(Map.of("bootstrap.servers", servers))) {
            admin.deleteRecords(Map.of(new TopicPartition(topic, 0), RecordsToDelete.beforeOffset(6)))
                    .all()
                    .get();
        }
        KafkaStreamSource<String, String> source = KafkaStreamSource.of(servers, topic);
        byte[] kept = ByteBuffer.allocate(8).putLong(2).array();
        try (var reader = source.open(source.splits(task()).get(0), kept, task())) {
            assertEquals(6, offset(reader.position()), "the oldest retained record, not the lost offset");
            List<String> rest = drain(reader, 4, new ArrayList<>()).stream()
                    .map(KafkaRecord::value)
                    .toList();
            assertEquals(List.of("v6", "v7", "v8", "v9"), rest);
        }
    }

    @Test
    void fromLatestSkipsTheRecordsAlreadyThere() throws Exception {
        String topic = topic(1);
        produce(topic, 3);
        KafkaStreamSource<String, String> source =
                KafkaStreamSource.<String, String>of(servers, topic).fromLatest();
        try (var reader = source.open(source.splits(task()).get(0), null, task())) {
            assertEquals(3, offset(reader.position()));
            produce(topic, 1, 3);
            assertEquals(
                    List.of("v3"),
                    drain(reader, 1, new ArrayList<>()).stream()
                            .map(KafkaRecord::value)
                            .toList());
        }
    }

    @Test
    void theSinkSendsEachElementAndPrepareWaitsForKafka() throws Exception {
        String topic = topic(2);
        StreamSink<String> sink = KafkaStreamSink.<String>of(servers, topic).keyedBy(s -> s.substring(0, 1));
        try (var writer = sink.open(0, 1, task())) {
            for (int i = 0; i < 10; i++) {
                writer.write((i % 2 == 0 ? "a" : "b") + i);
            }
            byte[] prepared = writer.prepare(1);
            assertEquals(0, prepared.length);
            writer.commit(1, prepared);
        }
        List<ConsumerRecord<String, String>> records = consume(topic, 10);
        assertEquals(10, records.size());
        Map<String, Integer> partitionOfKey = new HashMap<>();
        for (var r : records) {
            assertEquals(r.key(), r.value().substring(0, 1));
            Integer before = partitionOfKey.putIfAbsent(r.key(), r.partition());
            assertTrue(before == null || before == r.partition(), "one partition per key");
        }
    }

    @Test
    void aRestartAfterKafkaAcknowledgesButBeforeCheckpointCompletionCanRepeatTheLastRecord() throws Exception {
        String topic = topic(1);
        StreamSink<String> sink = KafkaStreamSink.<String>of(servers, topic).keyedBy(id -> id);
        try (var writer = sink.open(0, 1, task())) {
            writer.write("before");
            writer.commit(1, writer.prepare(1));
            writer.write("during");
            writer.prepare(2); // Kafka has acknowledged it, the coordinator has not completed checkpoint 2.
        }
        assertEquals(
                List.of("before", "during"),
                consume(topic, 2).stream().map(ConsumerRecord::value).toList());

        try (var restarted = sink.open(0, 1, task())) {
            restarted.recover(1);
            restarted.write("during");
            restarted.write("after");
            restarted.commit(3, restarted.prepare(3));
        }
        var records = consume(topic, 4);
        assertEquals(
                List.of("before", "during", "during", "after"),
                records.stream().map(ConsumerRecord::value).toList());
        assertEquals(
                List.of(0L, 1L, 2L, 3L),
                records.stream().map(ConsumerRecord::offset).toList());
        assertEquals(records.get(1).key(), records.get(2).key());
    }

    // --- helpers ---

    private String topic(int partitions) throws Exception {
        String topic = "t-" + run;
        try (Admin admin = kafka.admin()) {
            admin.createTopics(List.of(new NewTopic(topic, partitions, (short) 1)))
                    .all()
                    .get();
        }
        return topic;
    }

    private static void produce(String topic, int count) {
        produce(topic, count, 0);
    }

    /** Values {@code v<from>}... spread round-robin over the partitions, keys none. */
    private static void produce(String topic, int count, int from) {
        Map<String, Object> settings = Map.of(
                ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, servers,
                ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName(),
                ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        try (var producer = new KafkaProducer<String, String>(settings)) {
            int partitions = producer.partitionsFor(topic).size();
            for (int i = from; i < from + count; i++) {
                producer.send(new ProducerRecord<>(topic, i % partitions, null, "v" + i));
            }
            producer.flush();
        }
    }

    private static List<ConsumerRecord<String, String>> consume(String topic, int count) {
        Map<String, Object> settings = Map.of(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, servers,
                ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName(),
                ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        List<ConsumerRecord<String, String>> records = new ArrayList<>();
        try (var consumer = new KafkaConsumer<String, String>(settings)) {
            List<TopicPartition> partitions = consumer.partitionsFor(topic).stream()
                    .map(p -> new TopicPartition(topic, p.partition()))
                    .toList();
            consumer.assign(partitions);
            consumer.seekToBeginning(partitions);
            long deadline = System.nanoTime() + Duration.ofSeconds(30).toNanos();
            while (records.size() < count && System.nanoTime() < deadline) {
                consumer.poll(WAIT).forEach(records::add);
            }
        }
        return records;
    }

    /** Polls until {@code count} records came, for at most 30 seconds. */
    private static List<KafkaRecord<String, String>> drain(
            StreamSource.Reader<KafkaRecord<String, String>> reader, int count, List<Long> times) throws Exception {
        List<KafkaRecord<String, String>> out = new ArrayList<>();
        long deadline = System.nanoTime() + Duration.ofSeconds(30).toNanos();
        while (out.size() < count && System.nanoTime() < deadline) {
            reader.poll(WAIT, emitter(out, times));
        }
        assertEquals(count, out.size());
        return out;
    }

    private static <T> StreamSource.Emitter<T> emitter(List<T> out, List<Long> times) {
        return new StreamSource.Emitter<>() {
            @Override
            public void emit(T element) {
                throw new AssertionError("a Kafka record has a timestamp");
            }

            @Override
            public void emit(T element, long eventTime) {
                out.add(element);
                times.add(eventTime);
            }
        };
    }

    private static long offset(byte[] position) {
        return ByteBuffer.wrap(position).getLong();
    }

    private static List<String> ids(List<? extends StreamSource.Split> splits) {
        return splits.stream().map(StreamSource.Split::id).toList();
    }

    private static TaskContext task() {
        return new TaskContext() {
            @Override
            public LegioNode legio() {
                return legio;
            }

            @Override
            public Member member() {
                return legio.localMember();
            }

            @Override
            public <K, V> LegioMap<K, V> map(String name) {
                return legio.memberMap(name);
            }
        };
    }
}
