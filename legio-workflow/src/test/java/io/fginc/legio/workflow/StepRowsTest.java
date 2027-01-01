package io.fginc.legio.workflow;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import io.fginc.legio.api.LegioException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.function.Consumer;
import java.util.stream.IntStream;
import org.junit.jupiter.api.Test;

class StepRowsTest {
    private final List<Integer> batches = new ArrayList<>();
    private final List<Integer> alone = new ArrayList<>();
    private final List<Integer> kept = new ArrayList<>();

    /// Keeps 100 entries, where a batch may fail.
    private void keep(Consumer<Map<byte[], byte[]>> disk) throws Exception {
        var entries = IntStream.range(0, 100)
                .mapToObj(i -> Map.entry(new byte[] {(byte) i}, new byte[0]))
                .toList();
        StepRows.Sink.keep(
                entries,
                batch -> {
                    batches.add(batch.size());
                    disk.accept(batch);
                    batch.keySet().forEach(key -> kept.add((int) key[0]));
                },
                entry -> {
                    alone.add((int) entry.getKey()[0]);
                    kept.add((int) entry.getKey()[0]);
                });
        assertEquals(
                IntStream.range(0, 100).boxed().toList(), kept.stream().sorted().toList());
    }

    private static LegioException refused() {
        return new LegioException("QUORUM requires 2 copies");
    }

    @Test
    void oneBatchIsEnoughWhenNothingFails() throws Exception {
        keep(batch -> {});
        assertEquals(List.of(100), batches);
        assertEquals(List.of(), alone);
    }

    @Test
    void afterAFailureOneEntryWaitsAndTheOthersGoTogether() throws Exception {
        keep(batch -> {
            if (batches.size() == 1) throw refused();
        });
        assertEquals(List.of(100, 50, 49), batches);
        assertEquals(List.of(0), alone);
    }

    @Test
    void aDiskTooSlowForABatchGetsSmallerOnes() throws Exception {
        keep(batch -> {
            if (batch.size() > 10) throw refused();
        });
        assertEquals(List.of(0, 1, 2, 3), alone);
        assertEquals(List.of(100, 50, 25, 12), batches.subList(0, 4));
    }

    @Test
    void anotherFailureStopsTheStep() {
        assertThrows(
                IllegalArgumentException.class,
                () -> keep(batch -> {
                    throw new IllegalArgumentException("too large");
                }));
    }
}
