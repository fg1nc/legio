package io.fginc.legio.dataset.api;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.TestMember;
import io.fginc.legio.internal.serial.DefaultSerializer;
import io.fginc.legio.spi.Serializer;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

/** The planner reads in place the sides of a join already spread like it, and the join stage pairs them. */
class CoPartitioningTest {

    private static final int CLUSTER = 8;
    private static final Serializer SERIALIZER = new DefaultSerializer(List.of(), Map.of(), false);

    private static DatasetPlan map(String name) {
        return new DatasetPlan.MapSource(name, CLUSTER);
    }

    private static DatasetPlan join(DatasetPlan left, DatasetPlan right, Partitioning p) {
        return new DatasetPlan.Join(
                left, right, p, p.isLikeMaps() ? CLUSTER : p.partitions(), DatasetPlan.JoinKind.INNER);
    }

    private static DatasetPlan mapValues(DatasetPlan plan) {
        return new DatasetPlan.Narrow(plan, new DatasetOps.MapValues((Dataset.Function<Object, Object>) v -> v));
    }

    private static DatasetPlan rekeyed(DatasetPlan plan) {
        return new DatasetPlan.Narrow(
                plan,
                new DatasetOps.ToEntry(
                        (Dataset.Function<Object, Object>) e -> ((Map.Entry<?, ?>) e).getKey(),
                        (Dataset.Function<Object, Object>) e -> e,
                        "toKeyed"));
    }

    private static JobPlan plan(DatasetPlan root) {
        return StagePlanner.plan(root, new StagePipeline.Collect());
    }

    @Test
    void twoMapsJoinInOneStageWithoutShuffle() {
        DatasetPlan joined = join(map("a"), mapValues(map("b")), Partitioning.likeMaps());

        JobPlan job = plan(joined);

        assertEquals(1, job.stages().size());
        assertEquals(
                List.of(new JobPlan.MapInput("a"), new JobPlan.MapInput("b")),
                job.stages().get(0).inputs());
        assertEquals(CLUSTER, job.stages().get(0).partitions());
        String explained = StagePlanner.explain(joined);
        assertTrue(explained.contains("join in place of map 'a' and map 'b' → mapValues"), explained);
        assertEquals(Partitioning.likeMaps(), joined.partitionedBy());
    }

    @Test
    void onlyTheSideThatIsNotSpreadLikeTheJoinIsShuffled() {
        JobPlan job = plan(join(rekeyed(map("a")), map("b"), Partitioning.likeMaps()));

        assertEquals(2, job.stages().size());
        assertEquals(
                List.of(new JobPlan.ShuffleInput(0), new JobPlan.MapInput("b")),
                job.stages().get(1).inputs());
        assertTrue(job.stages().get(1).readsMaps(), "the join stage runs on the primaries");
    }

    @Test
    void theResultOfAShuffleLikeTheMapsJoinsAMapWithoutAnotherShuffle() {
        DatasetPlan totals = new DatasetPlan.Exchange(
                rekeyed(map("orders")),
                Partitioning.likeMaps(),
                CLUSTER,
                new DatasetPlan.Reduce((Dataset.BinaryOperator<Object>) (x, y) -> x));
        JobPlan job = plan(join(map("customers"), totals, Partitioning.likeMaps()));

        assertEquals(2, job.stages().size(), "one shuffle for the reduce, none for the join");
        assertEquals(
                List.of(new JobPlan.MapInput("customers"), new JobPlan.ShuffleInput(0)),
                job.stages().get(1).inputs());
    }

    @Test
    void anotherPartitioningShufflesBothSides() {
        assertEquals(
                3, plan(join(map("a"), map("b"), Partitioning.hash(4))).stages().size());
        DatasetPlan slices = new DatasetPlan.Narrow(
                new DatasetPlan.SliceSource(List.of(List.of(), List.of())),
                new DatasetOps.ToEntry(
                        (Dataset.Function<Object, Object>) e -> e,
                        (Dataset.Function<Object, Object>) e -> e,
                        "toKeyed"));
        assertEquals(
                3, plan(join(slices, slices, Partitioning.hash(2))).stages().size());

        DatasetPlan hashed = new DatasetPlan.Exchange(slices, Partitioning.hash(2), 2, new DatasetPlan.Keep());
        assertEquals(
                3,
                plan(join(hashed, mapValues(hashed), Partitioning.hash(2)))
                        .stages()
                        .size(),
                "each side's own shuffle, then the join in place: no second shuffle of either side");
    }

    @Test
    void partitionByItsOwnPartitioningMovesNothing() {
        DatasetPlan same = new DatasetPlan.Exchange(map("a"), Partitioning.likeMaps(), CLUSTER, new DatasetPlan.Keep());
        assertEquals(1, plan(same).stages().size());

        DatasetPlan other = new DatasetPlan.Exchange(map("a"), Partitioning.hash(3), 3, new DatasetPlan.Keep());
        assertEquals(2, plan(other).stages().size());
    }

    @Test
    void aJoinInPlacePairsEveryValueOfEqualKeysAfterEachSidesOwnOps() throws Exception {
        JobPlan job = plan(join(
                new DatasetPlan.Narrow(
                        map("a"), new DatasetOps.MapValues((Dataset.Function<Object, Object>) v -> v + "!")),
                new DatasetPlan.Narrow(map("b"), new DatasetOps.FilterEntries((Dataset.BiPredicate<Object, Object>)
                        (k, v) -> !"skip".equals(v))),
                Partitioning.likeMaps()));
        StagePipeline pipeline =
                (StagePipeline) TestMember.decode(job.stages().get(0).pipeline());

        Iterator<Object> joined = pipeline.source()
                .open(
                        List.of(
                                records(Map.entry("k1", "a1"), Map.entry("k2", "a2"), Map.entry("k1", "a3")),
                                records(Map.entry("k1", "b1"), Map.entry("k2", "skip"), Map.entry("k3", "b3"))),
                        SERIALIZER);

        List<String> pairs = new ArrayList<>();
        joined.forEachRemaining(e -> pairs.add(e.toString()));
        pairs.sort(null);
        assertEquals(List.of("k1=Joined[left=a1!, right=b1]", "k1=Joined[left=a3!, right=b1]"), pairs);
    }

    @Test
    void sortedAndUnsortedOuterJoinsKeepDuplicateAndUnmatchedRows() {
        for (boolean sorted : List.of(false, true)) {
            for (DatasetPlan.JoinKind kind : List.of(DatasetPlan.JoinKind.LEFT, DatasetPlan.JoinKind.FULL)) {
                Iterator<Record> left =
                        records(Map.entry("a", "l"), Map.entry("b", "x"), Map.entry("b", "y"), Map.entry("d", "z"));
                Iterator<Record> right =
                        records(Map.entry("b", "1"), Map.entry("b", "1"), Map.entry("b", "2"), Map.entry("c", "3"));
                var inputs = sorted ? List.<Iterator<Record>>of(sorted(left), sorted(right)) : List.of(left, right);
                var joined = new StagePipeline.Joined(kind).open(inputs, SERIALIZER);
                List<String> rows = new ArrayList<>();
                joined.forEachRemaining(row -> {
                    Map.Entry<?, ?> entry = (Map.Entry<?, ?>) row;
                    var pair = (KeyedDataset.Joined<?, ?>) entry.getValue();
                    Object l = pair.left() instanceof KeyedDataset.Side<?> side ? side.value() : pair.left();
                    rows.add(entry.getKey() + ":" + l + ":" + ((KeyedDataset.Side<?>) pair.right()).value());
                });
                List<String> expected = new ArrayList<>(
                        List.of("a:l:null", "b:x:1", "b:x:1", "b:x:2", "b:y:1", "b:y:1", "b:y:2", "d:z:null"));
                if (kind == DatasetPlan.JoinKind.FULL) expected.add("c:null:3");
                assertEquals(
                        expected.stream().sorted().toList(),
                        rows.stream().sorted().toList());
            }
        }
    }

    private static SortedRecords sorted(Iterator<Record> records) {
        return new SortedRecords() {
            @Override
            public boolean hasNext() {
                return records.hasNext();
            }

            @Override
            public Record next() {
                return records.next();
            }
        };
    }

    @SafeVarargs
    private static Iterator<Record> records(Map.Entry<String, String>... entries) {
        List<Record> records = new ArrayList<>();
        for (Map.Entry<String, String> e : entries) {
            records.add(new Record(SERIALIZER.toBytes(e.getKey()), SERIALIZER.toBytes(e.getValue())));
        }
        return records.iterator();
    }
}
