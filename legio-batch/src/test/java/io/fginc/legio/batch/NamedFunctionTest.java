package io.fginc.legio.batch;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.batch.internal.CodeLoader;
import java.math.BigDecimal;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Supplier;
import org.junit.jupiter.api.Test;

class NamedFunctionTest {
    record Typed(String text, int small, long large, double rate, BigDecimal exact, boolean flag, Integer boxed)
            implements DurableBatch.Function<String> {
        @Override
        public String apply(long index, DurableBatch.Sources sources) {
            return index + text + small + large + rate + exact + flag + boxed;
        }
    }

    /** A record cannot keep data between two indices, the function it supplies can. */
    record Supplied(int start) implements Supplier<DurableBatch.Function<Integer>> {
        @Override
        public DurableBatch.Function<Integer> get() {
            return new Counting(start);
        }
    }

    static final class Counting implements DurableBatch.Function<Integer> {
        private int calls;

        Counting(int start) {
            calls = start;
        }

        @Override
        public Integer apply(long index, DurableBatch.Sources sources) {
            return calls++;
        }
    }

    record Elsewhere(int start) implements Supplier<String> {
        @Override
        public String get() {
            return "text";
        }
    }

    record Positive(int value) implements DurableBatch.Function<Integer> {
        Positive {
            if (value <= 0) throw new IllegalArgumentException("value must be positive");
        }

        @Override
        public Integer apply(long index, DurableBatch.Sources sources) {
            return value;
        }
    }

    record Unsupported(List<String> names) implements DurableBatch.Function<Integer> {
        @Override
        public Integer apply(long index, DurableBatch.Sources sources) {
            return 0;
        }
    }

    // Classes of this package come from the class path, so the frozen files can stay empty.
    private static DurableBatch.Function<?> create(Class<?> type, Map<String, String> parameters) {
        return NamedFunction.create(new CodeLoader(Map.of()), type.getName(), parameters);
    }

    private static void refused(String cause, Class<?> type, Map<String, String> parameters) {
        var refusal = assertThrows(IllegalArgumentException.class, () -> create(type, parameters));
        assertTrue(refusal.getMessage().contains(cause), refusal.getMessage());
    }

    @Test
    void eachComponentReadsItsOwnText() throws Exception {
        var parameters = Map.of(
                "text",
                " a=b ",
                "small",
                "-1",
                "large",
                "5000000000",
                "rate",
                "0.5",
                "exact",
                "1.10",
                "flag",
                "true",
                "boxed",
                "7");
        assertEquals(
                "3 a=b -150000000000.51.10true7",
                create(Typed.class, parameters).apply(3, null));
        var wrong = new HashMap<>(parameters);
        for (var bad : Map.of("small", "5000000000", "rate", "0,5", "flag", "yes", "exact", "", "boxed", "x")
                .entrySet()) {
            wrong.putAll(parameters);
            wrong.put(bad.getKey(), bad.getValue());
            refused("Parameter " + bad.getKey() + " expects ", Typed.class, wrong);
        }
    }

    @Test
    void aRecordMaySupplyAFunctionThatKeepsData() throws Exception {
        var function = create(Supplied.class, Map.of("start", "5"));
        assertEquals(5, function.apply(0, null));
        assertEquals(6, function.apply(0, null));
    }

    @Test
    void refusalsNameTheirCause() {
        refused("Unknown parameter other: ", Supplied.class, Map.of("start", "5", "other", "1"));
        refused("Missing parameter start", Supplied.class, Map.of());
        refused("does not supply a DurableBatch.Function", Elsewhere.class, Map.of("start", "5"));
        refused("is not a record", Counting.class, Map.of());
        refused("value must be positive", Positive.class, Map.of("value", "0"));
        refused("has type java.util.List", Unsupported.class, Map.of("names", "a"));
    }
}
