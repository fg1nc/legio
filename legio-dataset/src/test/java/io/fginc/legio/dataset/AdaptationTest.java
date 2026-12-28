package io.fginc.legio.dataset;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.Member;
import io.fginc.legio.dataset.Adaptation.Output;
import io.fginc.legio.dataset.Adaptation.Unit;
import io.fginc.legio.dataset.api.AdaptiveExecution;
import io.fginc.legio.dataset.api.JobPlan;
import io.fginc.legio.dataset.api.JobPlan.Partitioning;
import io.fginc.legio.dataset.api.JobPlan.ResultOutput;
import io.fginc.legio.dataset.api.JobPlan.ShuffleInput;
import io.fginc.legio.dataset.api.JobPlan.ShuffleOutput;
import io.fginc.legio.dataset.api.JobPlan.SliceInput;
import io.fginc.legio.dataset.api.JobPlan.Stage;
import io.fginc.legio.dataset.api.Record;
import io.fginc.legio.dataset.api.SortedRecords;
import io.fginc.legio.engine.Codec;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.junit.jupiter.api.Test;

/** The decisions of adaptive stages, speculation, and how both travel and are kept. */
class AdaptationTest {

    private static final AdaptiveExecution SMALL =
            AdaptiveExecution.DEFAULT.withTargetPartitionBytes(100).withSkew(4, 1000);

    @Test
    void smallPartitionsAreGroupedByTheMemberHoldingThemAndEmptyOnesTogether() {
        // a holds partitions 0, 2, 4 (10 bytes each), b holds 1, 3; 5 and 6 are empty.
        List<Output> outputs = List.of(
                new Output("a", new long[] {10, 0, 10, 0, 10, 0, 0}),
                new Output("b", new long[] {0, 10, 0, 10, 0, 0, 0}));

        Adaptation adaptation = Adaptation.decide(7, outputs, List.of("a", "b"), 1, true, SMALL);

        assertNotNull(adaptation);
        List<Unit> units = adaptation.units();
        // Two members, one task each: at most 25 bytes a task.
        assertEquals(4, units.size(), units::toString);
        assertArrayEquals(new int[] {0, 2}, units.get(0).partitions());
        assertArrayEquals(new int[] {1, 3}, units.get(1).partitions());
        assertArrayEquals(new int[] {4}, units.get(2).partitions());
        assertArrayEquals(new int[] {5, 6}, units.get(3).partitions());
        assertEquals(3, adaptation.coalesced());
        assertEquals(0, adaptation.split());
        for (int u = 0; u < units.size(); u++) {
            assertEquals(u, units.get(u).id());
        }
    }

    @Test
    void aGroupStaysUnderItsTargetAndKeepsEveryTaskSlotBusy() {
        long[] sizes = new long[8];
        Arrays.fill(sizes, 30);
        List<Output> outputs = List.of(new Output("a", sizes));

        Adaptation big = Adaptation.decide(8, outputs, List.of("a"), 1, true, SMALL);
        assertNotNull(big);
        assertEquals(3, big.unitCount(), "a fourth partition of 30 bytes would pass the target of 100");
        for (Unit unit : big.units()) {
            assertTrue(unit.partitions().length <= 3, unit::toString);
        }

        assertNull(
                Adaptation.decide(8, outputs, List.of("a", "b"), 4, true, SMALL),
                "8 slots for 8 partitions: nothing to group");
    }

    @Test
    void aSkewedPartitionIsSplitInPiecesOverSeveralTasks() {
        long[] sizes = {50, 50, 50, 5_000, 50, 50};
        Adaptation adaptation =
                Adaptation.decide(6, List.of(new Output("a", sizes)), List.of("a", "b", "c"), 2, true, SMALL);

        assertNotNull(adaptation);
        assertEquals(1, adaptation.split());
        List<Unit> pieces =
                adaptation.units().stream().filter(u -> u.pieces() > 1).toList();
        assertEquals(6, pieces.size(), "as many pieces as task slots: " + pieces);
        for (int i = 0; i < pieces.size(); i++) {
            assertArrayEquals(new int[] {3}, pieces.get(i).partitions());
            assertEquals(i, pieces.get(i).piece());
        }

        assertEquals(
                0,
                Adaptation.decide(6, List.of(new Output("a", sizes)), List.of("a", "b", "c"), 2, false, SMALL)
                        .split(),
                "not when the stage cannot be split");
        assertEquals(
                0,
                Adaptation.decide(
                                6,
                                List.of(new Output("a", sizes)),
                                List.of("a", "b", "c"),
                                2,
                                true,
                                SMALL.withSkew(4, 10_000))
                        .split(),
                "smaller than the minimum");
    }

    @Test
    void noDecisionWithoutEverySizeOrWhenTurnedOff() {
        List<Output> unknown = List.of(new Output("a", new long[] {1, 1}), new Output("b", new long[0]));
        assertNull(Adaptation.decide(2, unknown, List.of("a", "b"), 1, true, SMALL));

        List<Output> known = List.of(new Output("a", new long[] {1, 1, 0, 0}));
        assertNotNull(Adaptation.decide(4, known, List.of("a"), 1, true, SMALL));
        assertNull(Adaptation.decide(4, known, List.of("a"), 1, true, SMALL.withAdaptive(false)));
    }

    @Test
    void piecesKeepEveryRecordOfAKeyTogetherAndSortedRecordsSorted() {
        List<Record> records = new ArrayList<>();
        for (int k = 0; k < 200; k++) {
            for (int v = 0; v < 3; v++) {
                records.add(new Record(new byte[] {(byte) (k >> 8), (byte) k}, new byte[] {(byte) v}));
            }
        }
        Map<String, Integer> pieceOfKey = new HashMap<>();
        int total = 0;
        int[] perPiece = new int[4];
        for (int piece = 0; piece < 4; piece++) {
            Iterator<Record> read = Pieces.of(sorted(records.iterator()), piece, 4);
            assertTrue(read instanceof SortedRecords);
            byte[] last = null;
            while (read.hasNext()) {
                Record r = read.next();
                Integer before = pieceOfKey.put(Arrays.toString(r.key()), piece);
                assertTrue(before == null || before == piece, "a key in two pieces");
                assertTrue(last == null || SortedRecords.compare(last, r.key()) <= 0);
                last = r.key();
                total++;
                perPiece[piece]++;
            }
        }
        assertEquals(records.size(), total);
        for (int n : perPiece) {
            assertTrue(n > records.size() / 8, Arrays.toString(perPiece));
        }
        assertTrue(!(Pieces.of(records.iterator(), 0, 2) instanceof SortedRecords));
    }

    @Test
    void anAdaptationTravelsInTheJobStateAndAnOlderStateStillReads() {
        Adaptation adaptation = new Adaptation(new int[] {0, 1, 0, 2}, new int[] {1, 3, 1});
        JobState state = JobState.start("owner", "token", 100, 50).withAdaptation(1, adaptation, 60);

        JobState read = JobState.decode(state.encode());
        assertEquals(Map.of(1, adaptation), read.adaptations());
        assertEquals(5, read.adaptations().get(1).unitCount());
        assertTrue(adaptation.toString().contains("piece 2/3"), adaptation::toString);

        // A state written before adaptations ends after its last write time (and has no submitter).
        byte[] current = JobState.start("o", "t", 1, 2).encode();
        int after = Integer.BYTES + 2 + "o".length() + Long.BYTES;
        JobState old = JobState.decode(Arrays.copyOf(current, current.length - after));
        assertEquals(Map.of(), old.adaptations());
        assertEquals(2, old.updated());
    }

    @Test
    void anAdaptationOfAThousandPartitionsStaysSmall() {
        long[] sizes = new long[1000];
        Arrays.fill(sizes, 1);
        Adaptation adaptation = Adaptation.decide(1000, List.of(new Output("a", sizes)), List.of("a"), 4, true, SMALL);
        byte[] bytes = Codec.encode(adaptation::write);
        assertTrue(bytes.length < 1_100, bytes.length + " bytes");
        assertEquals(adaptation, Codec.decode(bytes, Adaptation::read));
    }

    @Test
    void groupsAndPiecesMustBeConsistent() {
        assertThrows(IllegalArgumentException.class, () -> new Adaptation(new int[] {0, 0}, new int[] {2}));
        assertThrows(IllegalArgumentException.class, () -> new Adaptation(new int[] {0, 2}, new int[] {1, 1, 1}));
        assertThrows(IllegalArgumentException.class, () -> new Adaptation(new int[] {1}, new int[] {1}));
    }

    @Test
    void aTaskCarriesItsUnitsAndAnOlderTaskReadsAsWholePartitions() {
        Stage stage = twoStages().stages().get(1);
        Member member = new Member("3f2a9c1e-0000-4000-8000-000000000001", "10.0.0.11", 5701, false);
        List<List<TaskSpec.Location>> outputs = List.of(List.of(new TaskSpec.Location(4, member, 9)));
        Unit piece = new Unit(3, new int[] {2}, 1, 2);
        TaskSpec spec = new TaskSpec("job", "c", stage, new int[] {3, 0}, 7, outputs, List.of(piece));

        TaskSpec read = TaskSpec.decode(spec.encode());
        assertEquals(piece, read.unit(3));
        assertEquals(Unit.whole(0), read.unit(0));
        assertEquals(4, read.outputs().get(0).get(0).mapPartition());

        byte[] plain = new TaskSpec("job", "c", stage, new int[] {1}, 7, outputs).encode();
        byte[] older = Arrays.copyOf(plain, plain.length - Integer.BYTES);
        assertEquals(List.of(), TaskSpec.decode(older).units());
    }

    @Test
    void aTaskIsLateOnceMostOfTheRoundIsDoneAndItRanLongerThanTheOthers() {
        AdaptiveExecution settings = AdaptiveExecution.DEFAULT.withSpeculation(1.5, 0.75, Duration.ofMillis(100));
        List<Speculation.Task> tasks = List.of(
                new Speculation.Task(0, 200, false, false),
                new Speculation.Task(0, 220, false, false),
                new Speculation.Task(0, 240, false, false),
                new Speculation.Task(0, -1, false, false));

        assertEquals(List.of(), Speculation.late(tasks, 3, 4, 300, settings), "not 1.5 × the median yet");
        assertEquals(List.of(3), Speculation.late(tasks, 3, 4, 400, settings));
        assertEquals(List.of(), Speculation.late(tasks, 2, 4, 400, settings), "under 75 % done");
        assertEquals(List.of(), Speculation.late(tasks, 3, 4, 400, settings.withSpeculation(false)));

        List<Speculation.Task> copied = List.of(
                new Speculation.Task(0, 200, false, false),
                new Speculation.Task(0, -1, false, true),
                new Speculation.Task(300, -1, true, false));
        assertEquals(List.of(), Speculation.late(copied, 3, 4, 10_000, settings), "once, and never a copy");

        List<Speculation.Task> quick =
                List.of(new Speculation.Task(0, 2, false, false), new Speculation.Task(0, -1, false, false));
        assertEquals(List.of(), Speculation.late(quick, 1, 1, 50, settings));
        assertEquals(List.of(), Speculation.late(quick, 3, 4, 50, settings), "younger than the minimum delay");
        assertEquals(List.of(1), Speculation.late(quick, 3, 4, 101, settings));
    }

    @Test
    void settingsAreChecked() {
        assertThrows(
                IllegalArgumentException.class,
                () -> AdaptiveExecution.DEFAULT.withSpeculation(0.5, 0.75, Duration.ZERO));
        assertThrows(
                IllegalArgumentException.class, () -> AdaptiveExecution.DEFAULT.withSpeculation(2, 1.5, Duration.ZERO));
        assertThrows(IllegalArgumentException.class, () -> AdaptiveExecution.DEFAULT.withSkew(1, 10));
        assertThrows(IllegalArgumentException.class, () -> AdaptiveExecution.DEFAULT.withTargetPartitionBytes(0));
        Set<Boolean> off =
                new HashSet<>(List.of(AdaptiveExecution.OFF.speculation(), AdaptiveExecution.OFF.adaptive()));
        assertEquals(Set.of(false), off);
    }

    private static SortedRecords sorted(Iterator<Record> records) {
        List<Record> all = new ArrayList<>();
        records.forEachRemaining(all::add);
        all.sort((x, y) -> SortedRecords.compare(x.key(), y.key()));
        Iterator<Record> it = all.iterator();
        return new SortedRecords() {
            @Override
            public boolean hasNext() {
                return it.hasNext();
            }

            @Override
            public Record next() {
                return it.next();
            }
        };
    }

    private static JobPlan twoStages() {
        Stage map = new Stage(
                0,
                2,
                List.of(new SliceInput(List.of(List.of(new byte[] {1}), List.of()))),
                new ShuffleOutput(0, new Partitioning(false, 4)),
                new byte[] {9});
        Stage reduce = new Stage(1, 4, List.of(new ShuffleInput(0)), new ResultOutput(), new byte[] {8});
        return new JobPlan(List.of(map, reduce));
    }
}
