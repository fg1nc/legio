package io.fginc.legio.internal.data;

import static org.junit.jupiter.api.Assertions.assertEquals;

import io.fginc.legio.Member;
import io.fginc.legio.internal.partition.PartitionTable;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

/** The comparison of block counts; {@code LegioFilesCopiesTest} covers it between real nodes. */
class BlockCopiesTest {

    private final Member a = new Member("00000000-0000-4000-8000-00000000000a", "127.0.0.1", 5701, false);
    private final Member b = new Member("00000000-0000-4000-8000-00000000000b", "127.0.0.1", 5702, false);
    private final Member c = new Member("00000000-0000-4000-8000-00000000000c", "127.0.0.1", 5703, false);

    @Test
    void aBackupWithFewerBlocksLacksTheDifference() {
        PartitionTable table = PartitionTable.of(List.of(a, b), 4, 1);
        Map<Integer, Integer> own = Map.of(0, 5, 1, 2, 2, 3);
        Map<Integer, Integer> there = Map.of(0, 3, 2, 4);
        String backup = b.uuid();
        assertEquals(Map.of(0, 2, 1, 2), BlockCopies.gaps(own, table, Map.of(backup, there), 2));
    }

    @Test
    void theBackupThatLacksTheMostCounts() {
        PartitionTable table = PartitionTable.of(List.of(a, b, c), 1, 2);
        Map<String, Map<Integer, Integer>> held =
                Map.of(a.uuid(), Map.of(0, 5), b.uuid(), Map.of(0, 4), c.uuid(), Map.of(0, 2));
        assertEquals(Map.of(0, 3), BlockCopies.gaps(Map.of(0, 5), table, held, 3));
    }

    @Test
    void aBackupThatDidNotAnswerIsNotCounted() {
        PartitionTable table = PartitionTable.of(List.of(a, b), 1, 1);
        assertEquals(Map.of(), BlockCopies.gaps(Map.of(0, 5), table, Map.of(), 2));
    }

    @Test
    void withTooFewMembersEveryBlockLacksACopy() {
        PartitionTable table = PartitionTable.of(List.of(a), 2, 1);
        assertEquals(Map.of(0, 5, 1, 1), BlockCopies.gaps(Map.of(0, 5, 1, 1), table, Map.of(), 2));
    }

    @Test
    void onlyWhatTwoRoundsInARowSeeIsReported() {
        BlockCopies copies = new BlockCopies(1, null, null, null, null, map -> true);
        copies.settle(Map.of(0, 5));
        assertEquals(0, copies.lacking(), "maybe blocks on their way");
        copies.settle(Map.of(0, 3, 1, 4));
        assertEquals(3, copies.lacking());
        copies.settle(Map.of(1, 4));
        assertEquals(4, copies.lacking());
        copies.settle(Map.of());
        assertEquals(0, copies.lacking());
    }
}
