package io.fginc.legio;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.dataset.api.AdaptiveExecution;
import io.fginc.legio.dataset.api.Dataset;
import io.fginc.legio.dataset.api.DatasetOptions;
import io.fginc.legio.dataset.api.DatasetStats;
import io.fginc.legio.dataset.api.Datasets;
import io.fginc.legio.dataset.api.KeyedDataset;
import io.fginc.legio.dataset.api.Partitioning;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeSet;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import java.util.stream.LongStream;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** Datasets on three real nodes in this JVM. */
class DatasetTest {

    /** Elements seen by {@code foreach}, per test run. */
    private static final Map<String, Set<Object>> SEEN = new ConcurrentHashMap<>();

    private final List<LegioNode> started = new CopyOnWriteArrayList<>();
    private final String cluster = "dataset-" + UUID.randomUUID();
    private LegioNode a;
    private LegioNode b;
    private LegioNode c;

    @BeforeEach
    void startCluster() {
        int[] ports = TestPorts.free(3);
        a = start(ports[0], ports);
        b = start(ports[1], ports);
        c = start(ports[2], ports);
        await(
                "3 members",
                () -> List.of(a, b, c).stream()
                        .allMatch(n -> n.isReady()
                                && n.members().size() == 3
                                && n.serviceDirectory()
                                                .targets(Datasets.SERVICE)
                                                .size()
                                        == 3));
    }

    @AfterEach
    void stopAll() {
        started.forEach(l -> l.node().crash());
    }

    @Test
    void repartitionSpreadsSingletonInputsAndWrapsAround() {
        try (LegioNode node = LegioNode.start(LegioConfig.builder()
                .service(io.fginc.legio.dataset.api.Datasets.SERVICE)
                .clusterName("round-robin-" + UUID.randomUUID())
                .multicast(false)
                .persistIdentity(false)
                .port(TestPorts.free(1)[0])
                .option(DatasetOptions.ADAPTIVE, AdaptiveExecution.OFF)
                .build())) {
            List<Integer> input = IntStream.range(0, 8).boxed().toList();
            for (int sources : List.of(1, 8)) {
                Dataset<Integer> data =
                        Datasets.on(node).fromCollection(input, sources).repartition(8);
                assertEquals(input, data.collect().stream().sorted().toList());
                assertEquals(List.of(1, 1, 1, 1, 1, 1, 1, 1), sizes(data));
                assertEquals(List.of(2, 2, 2, 2), sizes(data.repartition(4)));
            }
        }
    }

    @Test
    void repartitionKeepsDuplicatesAcrossMembersBeforeAKeyedReduction() {
        var data = Datasets.on(a).fromCollection(List.of(3, 5, 5, 5, 3, 7), 6).repartition(4);
        assertThrows(IllegalArgumentException.class, () -> data.repartition(0));
        assertTrue(data.explain().contains("round robin"));
        assertEquals(
                Map.of(3, 2, 5, 3, 7, 1),
                data.toKeyed(i -> i, i -> 1).reduceByKey(Integer::sum).collectAsMap());
    }

    @Test
    void someKeysOfAMapAreReadAlone() {
        LegioMap<Object, Object> map = a.memberMap("some-keys");
        for (int i = 0; i < 50; i++) {
            map.put(i, "v" + i);
        }
        map.put(7L, "another class");
        map.remove(3);
        var datasets = Datasets.on(b);
        var some = datasets.<Object, Object>fromMap("some-keys", List.of(1, 40, 1, 3, 99, 7L));
        assertEquals(Map.of(1, "v1", 40, "v40", 7L, "another class"), some.collectAsMap());
        assertEquals(3, some.count());
        assertEquals(3, some.entries().count());
        assertEquals(0, datasets.fromMap("some-keys", List.of()).count());
        assertEquals(datasets.fromMap("some-keys").partitions(), some.partitions());
        assertTrue(some.explain().contains("5 keys of map 'some-keys'"), some::explain);
        // Co-partitioned with the map, like a read of every entry.
        assertEquals(
                3,
                some.join(datasets.<Object, Object>fromMap("some-keys"))
                        .collectAsMap()
                        .size());
    }

    private static List<Integer> sizes(Dataset<Integer> data) {
        return data.mapPartitions(it -> {
                    int count = 0;
                    while (it.hasNext()) {
                        it.next();
                        count++;
                    }
                    return List.of(count).iterator();
                })
                .collect();
    }

    @Test
    void aWordCountShufflesOnceAndCountsEveryWord() {
        List<String> lines = List.of("to be or not to be", "that is the question", "to be is to do");
        Map<String, Integer> counts = Datasets.on(a)
                .fromCollection(lines, 2)
                .flatMap(line -> Arrays.asList(line.split(" ")))
                .toKeyed(word -> word, word -> 1)
                .reduceByKey(Integer::sum)
                .collectAsMap();

        Map<String, Integer> expected = new HashMap<>();
        lines.forEach(line -> Arrays.stream(line.split(" ")).forEach(w -> expected.merge(w, 1, Integer::sum)));
        assertEquals(expected, counts);
    }

    @Test
    void outerJoinsPreserveEveryPairAndEveryUnmatchedOccurrence() {
        var left = Datasets.on(a)
                .fromCollection(List.of("a1", "b1", "a1", "b2"), 3)
                .keyBy(s -> s.substring(0, 1));
        var right = Datasets.on(a)
                .fromCollection(List.of("b3", "c4", "b4", "b3", "c5"), 4)
                .keyBy(s -> s.substring(0, 1));
        var byKey = Partitioning.hash(1);
        KeyedDataset<String, KeyedDataset.Joined<String, KeyedDataset.Side<String>>> keptLeft =
                left.leftJoin(right, byKey);
        var both = left.fullJoin(right, byKey);
        assertTrue(Datasets.on(a).jobs().isEmpty());
        assertTrue(keptLeft.explain().contains("left join of shuffles"));
        assertTrue(both.explain().contains("full join of shuffles"));
        assertEquals(1, both.partitions());

        List<String> expected = List.of("a1:-", "a1:-", "b1:b3", "b1:b3", "b1:b4", "b2:b3", "b2:b3", "b2:b4");
        assertEquals(
                expected,
                keptLeft
                        .values()
                        .map(p -> p.left() + ":"
                                + (p.right().present() ? p.right().value() : "-"))
                        .collect()
                        .stream()
                        .sorted()
                        .toList());
        List<String> withRight = new ArrayList<>(List.of("-:c4", "-:c5"));
        withRight.addAll(expected);
        assertEquals(
                withRight,
                both
                        .values()
                        .map(p -> (p.left().present() ? p.left().value() : "-") + ":"
                                + (p.right().present() ? p.right().value() : "-"))
                        .collect()
                        .stream()
                        .sorted()
                        .toList());

        var noLeft = left.filter((k, v) -> false);
        var noRight = right.filter((k, v) -> false);
        assertEquals(0, noLeft.leftJoin(right).count());
        assertEquals(5, noLeft.fullJoin(right).count());
        assertEquals(4, left.fullJoin(noRight).count());
        assertEquals(0, noLeft.fullJoin(noRight).count());
    }

    @Test
    void outerJoinsReadMapsInPlaceAndDistinguishANullValueFromAMissingEntry() {
        a.<String, String>memberMap("left").putAll(Map.of("a", "A", "b", "B"));
        b.<String, Integer>memberMap("right").putAll(Map.of("b", 1, "c", 2));
        var left = Datasets.on(c).<String, String>fromMap("left");
        var right = Datasets.on(c).<String, Integer>fromMap("right").mapValues(i -> i == 1 ? null : i);
        var full = left.fullJoin(right);
        assertEquals(1, full.explain().lines().count(), full.explain());
        assertTrue(full.explain().contains("full join in place"));
        assertEquals(
                Map.of(
                        "a", new KeyedDataset.Joined<>(KeyedDataset.Side.of("A"), KeyedDataset.Side.absent()),
                        "b", new KeyedDataset.Joined<>(KeyedDataset.Side.of("B"), KeyedDataset.Side.of(null)),
                        "c", new KeyedDataset.Joined<>(KeyedDataset.Side.absent(), KeyedDataset.Side.of(2))),
                full.collectAsMap());
        var keptLeft = left.leftJoin(right);
        assertEquals(1, keptLeft.explain().lines().count(), keptLeft.explain());
        assertEquals(
                Map.of(
                        "a", new KeyedDataset.Joined<>("A", KeyedDataset.Side.absent()),
                        "b", new KeyedDataset.Joined<>("B", KeyedDataset.Side.of(null))),
                keptLeft.collectAsMap());
        assertThrows(
                IllegalArgumentException.class,
                () -> left.fullJoin(Datasets.on(b).fromMap("right")));
        assertThrows(NullPointerException.class, () -> left.leftJoin(right, null));
    }

    @Test
    void explainShowsOneStagePerShuffle() {
        KeyedDataset<String, Integer> counts = Datasets.on(a)
                .fromCollection(List.of("a b", "b c"), 2)
                .flatMap(line -> Arrays.asList(line.split(" ")))
                .toKeyed(word -> word, word -> 1)
                .reduceByKey(Integer::sum, Partitioning.hash(3));
        String plan = counts.explain();

        assertEquals(2, plan.lines().count(), plan);
        assertTrue(plan.lines().findFirst().orElseThrow().startsWith("Stage 0 (2 tasks)"), plan);
        assertTrue(plan.contains("shuffle 0"), plan);
        assertTrue(plan.lines().skip(1).findFirst().orElseThrow().startsWith("Stage 1 (3 tasks)"), plan);
        assertEquals(3, counts.partitions());
    }

    @Test
    void rangeCountReduceAndFilterSplitTheWorkInSlices() {
        Dataset<Long> numbers = Datasets.on(a).range(0, 10_000, 8);

        assertEquals(10_000, numbers.count());
        assertEquals(Optional.of(LongStream.range(0, 10_000).sum()), numbers.reduce(Long::sum));
        assertEquals(5_000, numbers.filter(n -> n % 2 == 0).count());
        assertEquals(Optional.empty(), numbers.filter(n -> n < 0).reduce(Long::sum));
        assertEquals(8, numbers.partitions());
    }

    @Test
    void unionPreservesEveryOccurrenceAcrossDifferentPartitionsAndCaches() {
        var left = Datasets.on(a).fromCollection(List.of("a", "a", "b"), 2);
        var right = Datasets.on(a).fromCollection(List.of("a", "b", "c"), 5);
        var expected = List.of("a", "a", "a", "b", "b", "c");
        assertEquals(1, left.union(right).explain().lines().count());
        assertEquals(expected, left.union(right).collect().stream().sorted().toList());
        var cached = right.map(String::toUpperCase).cache();
        try {
            var union = left.union(cached.map(String::toLowerCase));
            assertTrue(union.explain().contains("union of shuffles"));
            assertEquals(expected, union.collect().stream().sorted().toList());
            assertEquals(
                    Map.of("a", 3L, "b", 2L, "c", 1L), union.countBy(s -> s).collectAsMap());
        } finally {
            cached.unpersist();
        }
    }

    @Test
    void intersectionUsesSerializedEqualityAndRemovesDuplicatesBeforeJoining() {
        var left = Datasets.on(a).range(0, 1000, 4).map(n -> new byte[] {(byte) (n % 3)});
        var right = Datasets.on(a).range(0, 1200, 7).map(n -> new byte[] {(byte) (n % 3 + 1)});
        var common = left.intersection(right);
        assertEquals(3, common.explain().lines().count());
        assertTrue(common.explain().contains("join in place"));
        assertEquals(
                List.of(1, 2),
                common.map(v -> (int) v[0]).collect().stream().sorted().toList());
    }

    @Test
    void setOperationsAcceptEmptySidesAndRejectForeignNodes() {
        var empty = Datasets.on(a).range(0, 0, 3);
        var values = Datasets.on(a).range(1, 4, 2);
        assertEquals(3, empty.union(values).count());
        assertEquals(3, values.union(empty).count());
        assertEquals(0, empty.union(empty).count());
        assertEquals(0, empty.intersection(values).count());
        assertEquals(0, values.intersection(empty).count());
        assertEquals(0, values.intersection(Datasets.on(a).range(5, 9, 3)).count());
        var foreign = Datasets.on(b).range(0, 1, 1);
        assertThrows(IllegalArgumentException.class, () -> empty.union(foreign));
        assertThrows(IllegalArgumentException.class, () -> empty.intersection(foreign));
    }

    @Test
    void distinctKeepsOneCopyOfEachElement() {
        List<Integer> withDuplicates =
                IntStream.range(0, 300).map(i -> i % 37).boxed().toList();

        List<Integer> distinct =
                Datasets.on(b).fromCollection(withDuplicates, 5).distinct().collect();

        assertEquals(37, distinct.size());
        assertEquals(new TreeSet<>(withDuplicates), new TreeSet<>(distinct));
    }

    @Test
    void collectKeepsTheOrderOfPartitionsAndElements() {
        List<Integer> numbers = IntStream.range(0, 100).boxed().toList();

        assertEquals(
                numbers.stream().map(i -> i * 2).toList(),
                Datasets.on(a).fromCollection(numbers, 7).map(i -> i * 2).collect());
    }

    @Test
    void aJoinPairsTheValuesOfEqualKeys() {
        KeyedDataset<Integer, String> names =
                Datasets.on(a).fromCollection(List.of(1, 2, 3, 4), 2).toKeyed(i -> i, i -> "n" + i);
        KeyedDataset<Integer, Integer> squares =
                Datasets.on(a).fromCollection(List.of(2, 3, 4, 5, 3), 3).toKeyed(i -> i, i -> i * i);

        List<String> joined = names.join(squares)
                .entries()
                .map(e -> e.getKey() + ":" + e.getValue().left() + ":"
                        + e.getValue().right())
                .collect();

        assertEquals(
                List.of("2:n2:4", "3:n3:9", "3:n3:9", "4:n4:16"),
                joined.stream().sorted().toList());
    }

    @Test
    void statisticsCombineCountsBeforeAveragingUnequalPartitions() {
        var rows = Datasets.on(a)
                .fromCollection(List.of(List.of(10), List.of(20, 30, 40)), 2)
                .flatMap(values -> values);
        assertEquals(
                new Dataset.Statistics(4, 100, 10, 40),
                rows.statistics(Integer::longValue).orElseThrow());
        assertEquals(25.0, rows.avg(n -> n).orElseThrow());
        assertEquals(100L, rows.sum(n -> n));
        assertEquals(10L, rows.min(n -> n).orElseThrow());
        assertEquals(40L, rows.max(n -> n).orElseThrow());
        var keyed = rows.keyBy(n -> n == 30);
        assertEquals(
                Map.of(false, new Dataset.Statistics(3, 70, 10, 40), true, Dataset.Statistics.of(30)),
                keyed.statisticsByKey(Integer::longValue).collectAsMap());
        var states = keyed.aggregateByKey(Object::toString, String::concat, Partitioning.hash(3));
        assertEquals(3, states.partitions());
        assertEquals(Map.of(false, "102040", true, "30"), states.collectAsMap());
    }

    @Test
    void emptyPartitionsContributeNoSummaryOrKey() {
        var empty = Datasets.on(a).range(0, 0, 4);
        assertEquals(0, empty.sum(n -> n));
        assertTrue(empty.avg(n -> n).isEmpty());
        assertTrue(empty.statistics(n -> n).isEmpty());
        assertTrue(empty.min(n -> n).isEmpty());
        assertTrue(empty.max(n -> n).isEmpty());
        assertEquals(Map.of(), empty.keyBy(n -> n).statisticsByKey(n -> n).collectAsMap());
        assertEquals(
                Dataset.Statistics.of(-10),
                Datasets.on(a).range(-10, -9, 4).statistics(n -> n).orElseThrow());
    }

    @Test
    void numericOverflowFailsInsteadOfWrappingAndDoesNotAffectExtrema() {
        var rows = Datasets.on(a).fromCollection(List.of(Long.MAX_VALUE, 1L), 2);
        assertThrows(ArithmeticException.class, () -> rows.sum(n -> n));
        assertThrows(ArithmeticException.class, () -> rows.avg(n -> n));
        assertThrows(
                ArithmeticException.class,
                () -> new Dataset.Statistics(Long.MAX_VALUE, 0, 0, 0).merge(Dataset.Statistics.of(0)));
        assertEquals(1L, rows.min(n -> n).orElseThrow());
        assertEquals(Long.MAX_VALUE, rows.max(n -> n).orElseThrow());
    }

    @Test
    void countByStaysLazyAndSavesTheCountsAcrossMembers() {
        Dataset<String> cities =
                Datasets.on(a).<String, String>fromMap("orders").values();
        KeyedDataset<String, Long> counts = cities.countBy(city -> city);
        String plan = counts.explain();
        assertEquals(2, plan.lines().count(), plan);
        assertTrue(plan.contains("shuffle 0"), plan);
        assertTrue(Datasets.on(a).jobs().isEmpty(), "planning the count must not submit a job");

        b.<String, String>memberMap("orders").putAll(Map.of("a", "Paris", "b", "Lyon", "c", "Paris", "d", "Nice"));
        counts.saveToMap("byCity");
        assertEquals(Map.of("Paris", 2L, "Lyon", 1L, "Nice", 1L), new HashMap<>(c.<String, Long>memberMap("byCity")));
    }

    @Test
    void countByKeyCountsRepeatedValuesAndCanFeedAJoin() {
        var values = Datasets.on(a).fromCollection(List.of("a", "bb", "a", "cc", "ddd", "bb"), 6);
        KeyedDataset<Integer, Long> counts = values.keyBy(String::length).countByKey();
        var labels = Datasets.on(a).fromCollection(List.of("x", "yy", "zzz"), 3).keyBy(String::length);
        var joined = counts.join(labels);
        assertTrue(Datasets.on(a).jobs().isEmpty());
        assertEquals(
                Map.of(
                        1,
                        new KeyedDataset.Joined<>(2L, "x"),
                        2,
                        new KeyedDataset.Joined<>(3L, "yy"),
                        3,
                        new KeyedDataset.Joined<>(1L, "zzz")),
                joined.collectAsMap());
        assertEquals(values.countBy(String::length).collectAsMap(), counts.collectAsMap());
    }

    @Test
    void countByUsesSerializedKeysAndProducesNoEntryForAnEmptyInput() {
        Dataset<Integer> data = Datasets.on(a).fromCollection(List.of(1, 2, 1, 3, 1, 2), 4);
        var counts = data.countBy(i -> new byte[] {i.byteValue()});
        assertEquals(
                List.of(1L, 2L, 3L), counts.values().collect().stream().sorted().toList());
        var empty = data.filter(i -> false);
        assertEquals(Map.of(), empty.countBy(i -> i).collectAsMap());
        assertEquals(Map.of(), empty.keyBy(i -> i).countByKey().collectAsMap());
        assertThrows(NullPointerException.class, () -> data.countBy(null));
    }

    @Test
    void groupByKeyGathersEveryValue() {
        Map<Integer, List<Integer>> groups = Datasets.on(c)
                .fromCollection(IntStream.range(0, 30).boxed().toList(), 4)
                .keyBy(i -> i % 3)
                .groupByKey()
                .collectAsMap();

        assertEquals(Set.of(0, 1, 2), groups.keySet());
        groups.forEach((k, v) -> assertEquals(
                IntStream.range(0, 30).filter(i -> i % 3 == k).boxed().toList(),
                v.stream().sorted().toList()));
    }

    @Test
    void aMapIsReadWhereItLivesAndResultsAreSavedToAnotherMap() {
        LegioMap<String, Integer> orders = a.memberMap("orders");
        Map<String, Integer> totals = new HashMap<>();
        for (int i = 0; i < 500; i++) {
            orders.put("order-" + i, i);
            totals.merge("customer-" + i % 7, i, Integer::sum);
        }

        Datasets.on(a)
                .<String, Integer>fromMap("orders")
                .entries()
                .toKeyed(e -> "customer-" + Integer.parseInt(e.getKey().substring(6)) % 7, Map.Entry::getValue)
                .reduceByKey(Integer::sum)
                .saveToMap("totals");

        assertEquals(totals, new HashMap<>(c.<String, Integer>memberMap("totals")));
        assertEquals(500, Datasets.on(b).fromMap("orders").count());
    }

    @Test
    void aShuffleWhoseKeysStayInTheirPartitionIsReadWithoutCrossingTheNetwork() {
        LegioMap<String, Integer> readings = a.memberMap("readings");
        Map<String, Integer> batch = new HashMap<>();
        Map<String, Integer> expected = new HashMap<>();
        for (int i = 0; i < 400; i++) {
            batch.put("sensor-" + i, i);
            expected.put("sensor-" + i, 2 * i + 1);
        }
        readings.putAll(batch);
        await("transfers done", () -> a.clusterInfo().join().migrations().isEmpty());
        DatasetStats before = clusterStats();

        // Re-keyed by the same key: the planner must shuffle, but each map task writes only the keys
        // of its own partition, so each reduce task runs where its whole input already is.
        Map<String, Integer> result = Datasets.on(c)
                .<String, Integer>fromMap("readings")
                .entries()
                .flatMap(e -> List.of(Map.entry(e.getKey(), e.getValue()), Map.entry(e.getKey(), e.getValue() + 1)))
                .toKeyed(Map.Entry::getKey, Map.Entry::getValue)
                .reduceByKey(Integer::sum)
                .collectAsMap();

        assertEquals(expected, result);
        DatasetStats job = clusterStats().minus(before);
        assertTrue(job.shuffleBytesWritten() > 0, job::toString);
        assertEquals(job.shuffleBytesWritten(), job.shuffleBytesReadLocally(), job.toString());
        assertEquals(0, job.shuffleBytesReadRemotely(), job.toString());
        assertEquals(1.0, job.localShare());
    }

    @Test
    void twoMapsKeyedAlikeJoinWithoutShuffle() {
        LegioMap<String, String> names = a.memberMap("names");
        LegioMap<String, Integer> ages = b.memberMap("ages");
        Map<String, String> expected = new HashMap<>();
        for (int i = 0; i < 300; i++) {
            names.put("id-" + i, "name-" + i);
            if (i % 3 == 0) {
                ages.put("id-" + i, i);
                expected.put("id-" + i, "name-" + i + "/" + (i + 1));
            }
        }
        DatasetStats before = clusterStats();

        KeyedDataset<String, KeyedDataset.Joined<String, Integer>> joined = Datasets.on(c)
                .<String, String>fromMap("names")
                .join(Datasets.on(c).<String, Integer>fromMap("ages").mapValues(age -> age + 1));
        Map<String, String> result = new HashMap<>();
        joined.collectAsMap().forEach((k, v) -> result.put(k, v.left() + "/" + v.right()));

        assertEquals(expected, result);
        assertEquals(1, joined.explain().lines().count(), joined.explain());
        DatasetStats job = clusterStats().minus(before);
        assertEquals(0, job.shuffleBytesWritten(), job.toString());
    }

    /** Lines keyed by order, regrouped by a shuffle, join the orders map where it is: affinities hold. */
    @Test
    void aShuffleLikeTheMapsJoinsAMapInPlaceEvenWithAffinityKeys() {
        LegioMap<OrderKey, String> orders = a.memberMap("orders");
        LegioMap<String, Integer> lines = a.memberMap("lines");
        Map<OrderKey, Integer> expected = new HashMap<>();
        for (int i = 0; i < 200; i++) {
            OrderKey order = new OrderKey("order-" + i, "customer-" + i % 9);
            orders.put(order, "open");
            for (int l = 0; l < 3; l++) {
                lines.put(order.order() + "#" + l + "@" + order.customer(), i + l);
            }
            expected.put(order, 3 * i + 3);
        }

        KeyedDataset<OrderKey, Integer> totals = Datasets.on(b)
                .<String, Integer>fromMap("lines")
                .entries()
                .toKeyed(
                        e -> new OrderKey(
                                e.getKey().substring(0, e.getKey().indexOf('#')),
                                e.getKey().substring(e.getKey().indexOf('@') + 1)),
                        Map.Entry::getValue)
                .reduceByKey(Integer::sum);
        KeyedDataset<OrderKey, KeyedDataset.Joined<String, Integer>> joined =
                Datasets.on(b).<OrderKey, String>fromMap("orders").join(totals);
        Map<OrderKey, Integer> result = new HashMap<>();
        joined.collectAsMap().forEach((k, v) -> result.put(k, v.right()));

        assertEquals(2, joined.explain().lines().count(), joined.explain());
        assertEquals(expected, result);
    }

    /** Two shuffled sides keyed by affinity keys are reduced and merge-joined back to the same keys. */
    @Test
    void affinityKeysComeBackWholeFromASortedReduceAndJoin() {
        Map<OrderKey, Integer> expected = new HashMap<>();
        for (int i = 0; i < 100; i++) {
            expected.put(new OrderKey("order-" + i, "customer-" + i % 7), 2 * i);
        }
        KeyedDataset<OrderKey, Integer> left = Datasets.on(b)
                .range(0, 200, 4)
                .toKeyed(n -> new OrderKey("order-" + n / 2, "customer-" + (n / 2) % 7), n -> (int) (n / 2))
                .reduceByKey(Integer::sum);
        KeyedDataset<OrderKey, String> right = Datasets.on(b)
                .range(0, 100, 3)
                .toKeyed(n -> new OrderKey("order-" + n, "customer-" + n % 7), n -> "o" + n);

        Map<OrderKey, Integer> sums = left.collectAsMap();
        Map<OrderKey, Integer> joined = new HashMap<>();
        left.join(right).collectAsMap().forEach((k, v) -> joined.put(k, v.left()));

        assertEquals(expected, sums);
        assertEquals(expected, joined);
    }

    /** An order placed with its customer. */
    record OrderKey(String order, String customer) implements AffinityKey {
        @Override
        public Object affinityKey() {
            return customer;
        }
    }

    @Test
    void mapPartitionsCallsTheFunctionOncePerPartition() {
        List<Integer> sizes = Datasets.on(a)
                .fromCollection(IntStream.range(0, 20).boxed().toList(), 4)
                .mapPartitions(elements -> {
                    int n = 0;
                    while (elements.hasNext()) {
                        elements.next();
                        n++;
                    }
                    return List.of(n).iterator();
                })
                .collect();

        assertEquals(List.of(5, 5, 5, 5), sizes);
    }

    @Test
    void foreachRunsOnTheMembersForEveryElement() {
        String run = UUID.randomUUID().toString();
        SEEN.put(run, ConcurrentHashMap.newKeySet());

        Datasets.on(a).range(0, 50, 5).foreach(n -> SEEN.get(run).add(n));

        assertEquals(LongStream.range(0, 50).boxed().collect(Collectors.toSet()), SEEN.remove(run));
    }

    @Test
    void aFailingFunctionFailsTheJobWithItsCause() {
        Dataset<Integer> failing =
                Datasets.on(a).fromCollection(List.of(1, 2, 0, 4), 2).map(i -> 10 / i);

        RuntimeException e = assertThrows(RuntimeException.class, failing::collect);
        boolean found = false;
        for (Throwable t = e; t != null && !found; t = t.getCause()) {
            found = t instanceof ArithmeticException
                    || String.valueOf(t.getMessage()).contains("ArithmeticException");
        }
        assertTrue(found, e::toString);
    }

    @Test
    void reduceByKeyRefusesNullsInsteadOfDroppingAKey() {
        List<String> words = List.of("a", "b", "a", "c", "a");
        // A function that gives null for a key used to remove that key from the result, silently.
        var nullFold =
                Datasets.on(a).fromCollection(words, 2).toKeyed(w -> w, w -> 1).reduceByKey((x, y) -> null);
        assertMessage(
                assertThrows(RuntimeException.class, nullFold::collectAsMap), "reduceByKey function returned null");
        // A null value used to fail with a bare NullPointerException from a HashMap.
        var nullValue = Datasets.on(a)
                .fromCollection(words, 2)
                .toKeyed(w -> w, w -> w.equals("b") ? null : 1)
                .reduceByKey(Integer::sum);
        assertMessage(
                assertThrows(RuntimeException.class, nullValue::collectAsMap), "reduceByKey cannot fold a null value");
    }

    private static void assertMessage(Throwable e, String expected) {
        boolean found = false;
        for (Throwable t = e; t != null && !found; t = t.getCause()) {
            found = String.valueOf(t.getMessage()).contains(expected);
        }
        assertTrue(found, e::toString);
    }

    @Test
    void anEmptyCollectionGivesAnEmptyResult() {
        assertEquals(List.of(), Datasets.on(a).fromCollection(List.of(), 3).collect());
        assertEquals(
                0, Datasets.on(a).<Integer>fromCollection(new ArrayList<>(), 3).count());
    }

    @Test
    void anAsyncActionCompletesItsFuture() throws Exception {
        assertEquals(100L, Datasets.on(a).range(0, 100, 4).countAsync().get(30, TimeUnit.SECONDS));
    }

    private DatasetStats clusterStats() {
        return Datasets.on(a)
                .localStats()
                .plus(Datasets.on(b).localStats())
                .plus(Datasets.on(c).localStats());
    }

    private LegioNode start(int port, int... seedPorts) {
        LegioConfig.Builder builder = LegioConfig.builder()
                .service(io.fginc.legio.dataset.api.Datasets.SERVICE)
                .clusterName(cluster)
                .bindAddress("127.0.0.1")
                .persistIdentity(false)
                .publicAddress("127.0.0.1")
                .port(port)
                .portAutoIncrement(false)
                .multicast(false)
                .banner(false)
                .probeInterval(Duration.ofMillis(100))
                .probeTimeout(Duration.ofMillis(50))
                .suspicionTimeout(Duration.ofMillis(1000))
                .syncInterval(Duration.ofMillis(300))
                .callTimeout(Duration.ofMillis(1500))
                .operationTimeout(Duration.ofSeconds(10));
        for (int seed : seedPorts) {
            builder.seeds("127.0.0.1:" + seed);
        }
        LegioNode legio = LegioNode.start(builder.build());
        started.add(legio);
        return legio;
    }

    private static void await(String what, BooleanSupplier condition) {
        long deadline = System.nanoTime() + Duration.ofSeconds(20).toNanos();
        while (System.nanoTime() < deadline) {
            if (condition.getAsBoolean()) {
                return;
            }
            try {
                Thread.sleep(20);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new AssertionError(e);
            }
        }
        throw new AssertionError("Timed out waiting for " + what);
    }
}
