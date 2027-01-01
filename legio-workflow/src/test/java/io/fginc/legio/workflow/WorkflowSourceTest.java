package io.fginc.legio.workflow;

import static org.junit.jupiter.api.Assertions.*;

import app.flow.Exposure;
import app.flow.Position;
import io.fginc.legio.batch.FrozenCode;
import java.util.List;
import java.util.stream.IntStream;
import org.junit.jupiter.api.Test;

class WorkflowSourceTest {
    static WorkflowSource source(String text) {
        return new WorkflowSource(
                "close-${day}",
                text,
                List.of(new WorkflowSource.Value("day", "2026-12-24", true), new WorkflowSource.Value("é", "", false)),
                List.of(
                        new WorkflowSource.Step("read", "CsvReader", 3, 5, List.of(), List.of("sum")),
                        new WorkflowSource.Step("sum", "Aggregate", 6, 6, List.of("read.left"), List.of("sum"))));
    }

    private static Workflow.Builder builder() {
        var builder = Workflow.named("close", new FrozenCode(Close.digest('c')));
        var input = builder.input(
                "positions", Close.snapshot("positions", Close.digest('1')), String.class, Position.class);
        builder.dataset("exposure", new Exposure(1, input));
        return builder;
    }

    @Test
    void comesBackFromItsBytes() {
        // Longer than what one call to writeUTF takes.
        var source = source("# é\n".repeat(50_000));
        byte[] bytes = source.encode();
        assertEquals(source, WorkflowSource.decode(bytes));
        assertTrue(WorkflowSource.is(bytes));
        assertFalse(WorkflowSource.is(Close.USUAL.build().definition().encode()));
        for (int length : IntStream.range(0, 40).toArray()) {
            byte[] cut = java.util.Arrays.copyOf(bytes, length);
            assertThrows(IllegalArgumentException.class, () -> WorkflowSource.decode(cut), "" + length);
        }
    }

    @Test
    void changesNeitherTheDefinitionNorTheKeys() {
        var alone = builder().build();
        var described = builder().source(source("a")).build();
        assertEquals(source("a"), described.source());
        assertEquals(alone.steps(), described.steps());
        assertArrayEquals(alone.definition().encode(), described.definition().encode());
    }

    @Test
    void refusesAFileThatIsTooLarge() {
        var large = source("a".repeat(WorkflowSource.MAX_BYTES));
        assertThrows(IllegalArgumentException.class, () -> builder().source(large));
    }
}
