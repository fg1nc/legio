package io.fginc.legio.stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.Member;
import io.fginc.legio.stream.api.StreamRuntime;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

class StreamPlacementTest {

    private final Member a = new Member("a", "host-a", 5701, false);
    private final Member b = new Member("b", "host-b", 5701, false);
    private final Member c = new Member("c", "host-c", 5701, false);

    private static StreamRuntime.Split split(String id, String... preferred) {
        return new StreamRuntime.Split(id, List.of(preferred), new byte[0]);
    }

    @Test
    void subtasksSpreadOverTheMembers() {
        StreamPlacement.Placement p = StreamPlacement.place(
                List.of(a, b, c),
                new int[] {3, 3},
                List.of(split("s0"), split("s1"), split("s2")),
                List.of(),
                Map.of());
        Map<String, Integer> load = new HashMap<>();
        p.members().forEach(op -> op.forEach(m -> load.merge(m, 1, Integer::sum)));
        assertEquals(Map.of("a", 2, "b", 2, "c", 2), load);
        assertEquals(3, new java.util.HashSet<>(p.assignment().values()).size(), "one split per source subtask");
    }

    @Test
    void aSourceSubtaskRunsWhereItsSplitsPreferAndKeepsThemAfterwards() {
        List<StreamRuntime.Split> splits =
                List.of(split("s0", "c"), split("s1", "host-b:5701"), split("s2", "host-a"), split("s3", "c"));
        StreamPlacement.Placement first =
                StreamPlacement.place(List.of(a, b, c), new int[] {3}, splits, List.of(), Map.of());
        for (StreamRuntime.Split s : splits) {
            int index = first.assignment().get(s.id());
            String member = first.members().get(0).get(index);
            assertEquals(StreamPlacement.preferred(s, List.of(a, b, c)), member, s.id());
        }

        // b leaves: its subtask moves, the splits keep their subtask.
        StreamPlacement.Placement second =
                StreamPlacement.place(List.of(a, c), new int[] {3}, splits, first.members(), first.assignment());
        assertEquals(first.assignment(), second.assignment());
        int moved = first.assignment().get("s1");
        assertNotEquals("b", second.members().get(0).get(moved));
        for (int i = 0; i < 3; i++) {
            if (i != moved) {
                assertEquals(
                        first.members().get(0).get(i), second.members().get(0).get(i));
            }
        }
    }

    @Test
    void newSplitsGoToTheSubtaskWithTheFewest() {
        List<StreamRuntime.Split> splits = new ArrayList<>();
        for (int i = 0; i < 7; i++) {
            splits.add(split("s" + i));
        }
        StreamPlacement.Placement p =
                StreamPlacement.place(List.of(a, b), new int[] {2, 4}, splits, List.of(), Map.of());
        long zero = p.assignment().values().stream().filter(i -> i == 0).count();
        assertTrue(zero == 3 || zero == 4, "balanced: " + p.assignment());
        assertEquals(4, p.members().get(1).size());
    }
}
