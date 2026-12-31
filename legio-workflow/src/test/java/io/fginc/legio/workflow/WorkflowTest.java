package io.fginc.legio.workflow;

import static io.fginc.legio.workflow.Close.CREDITS;
import static io.fginc.legio.workflow.Close.USUAL;
import static io.fginc.legio.workflow.Close.digest;
import static io.fginc.legio.workflow.Close.snapshot;
import static org.junit.jupiter.api.Assertions.*;

import app.flow.Counted;
import app.flow.Exposure;
import app.flow.Loss;
import app.flow.Position;
import app.flow.ReportRows;
import io.fginc.legio.TaskContext;
import io.fginc.legio.batch.FrozenCode;
import io.fginc.legio.batch.Snapshot;
import io.fginc.legio.dataset.api.DataSink;
import io.fginc.legio.dataset.api.DataSource;
import io.fginc.legio.dataset.api.Filter;
import io.fginc.legio.dataset.api.KeyedDataset;
import io.fginc.legio.spi.ServiceDirectory.Capability;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.Collections;
import java.util.EnumMap;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;
import org.junit.jupiter.api.io.TempDir;

class WorkflowTest {
    private final Workflow.Builder workflow = Workflow.named("test", new FrozenCode(digest('c')));

    private final Output<String, Position> positions =
            workflow.input("positions", snapshot("positions", digest('1')), String.class, Position.class);

    // --- graph

    @Test
    void aDiamondMixesBatchAndDatasetSteps() {
        var steps = USUAL.build().steps();
        assertEquals(
                List.of("positions", "exposure", "losses", "rates", "alone", "report", "publish"),
                steps.stream().map(Workflow.Step::name).toList());
        var byName = steps.stream().collect(Collectors.toMap(Workflow.Step::name, step -> step));
        assertEquals(Workflow.Kind.INPUT, byName.get("positions").kind());
        assertEquals(Workflow.Kind.BATCH, byName.get("losses").kind());
        assertEquals(Workflow.Kind.DATASET, byName.get("exposure").kind());
        assertEquals(List.of("positions"), byName.get("losses").dependsOn());
        assertEquals(List.of("positions"), byName.get("exposure").dependsOn());
        assertEquals(List.of("exposure", "losses"), byName.get("report").dependsOn());
        assertEquals(Workflow.Kind.EXPORT, byName.get("publish").kind());
        assertEquals(List.of("report"), byName.get("publish").dependsOn());
    }

    @Test
    void aLongChainIsSorted() {
        var last = positions;
        for (int i = 0; i < Definition.MAX_NODES - 1; i++) last = workflow.dataset("step-" + i, new Copy(last));
        assertEquals("step-998", workflow.build().steps().getLast().name());
        workflow.dataset("one-more", new Copy(last));
        assertRefused(workflow::build, "1001 inputs and steps", "group some of them");
    }

    @Test
    void aBuiltWorkflowNoLongerChanges() {
        workflow.batch("first", 0, 10, new Counted(1), CREDITS);
        var built = workflow.build();
        workflow.batch("second", 0, 10, new Counted(2), CREDITS);
        assertEquals(2, built.steps().size());
        assertEquals(3, workflow.build().steps().size());
    }

    // --- keys

    @Test
    void aChangeOnlyReachesItsDescendants() {
        assertChanged(
                new Close(digest('c'), digest('3'), digest('2'), 42, "rates", 1.5, 100, "daily"),
                "positions",
                "losses",
                "exposure",
                "report",
                "publish");
        assertChanged(
                new Close(digest('c'), digest('1'), digest('3'), 42, "rates", 1.5, 100, "daily"), "rates", "alone");
        assertChanged(
                new Close(digest('c'), digest('1'), digest('2'), 43, "rates", 1.5, 100, "daily"),
                "losses",
                "report",
                "publish");
        assertChanged(
                new Close(digest('c'), digest('1'), digest('2'), 42, "fx", 1.5, 100, "daily"),
                "losses",
                "report",
                "publish");
        assertChanged(
                new Close(digest('c'), digest('1'), digest('2'), 42, "rates", 2, 100, "daily"),
                "exposure",
                "report",
                "publish");
        assertChanged(
                new Close(digest('c'), digest('1'), digest('2'), 42, "rates", 1.5, 101, "daily"),
                "losses",
                "report",
                "publish");
        assertChanged(
                new Close(digest('d'), digest('1'), digest('2'), 42, "rates", 1.5, 100, "daily"),
                "losses",
                "exposure",
                "report",
                "publish",
                "alone");
        // The place where the rows go counts too.
        assertChanged(new Close(digest('c'), digest('1'), digest('2'), 42, "rates", 1.5, 100, "weekly"), "publish");
    }

    private static void assertChanged(Close other, String... expected) {
        var before = new HashSet<>(Close.keys(USUAL.build()));
        var changed = other.build().steps().stream()
                .filter(step -> !before.contains(step.name() + "=" + step.key()))
                .map(Workflow.Step::name)
                .collect(Collectors.toSet());
        assertEquals(Set.of(expected), changed);
    }

    @Test
    void creditsAndToleranceCountInTheKey() {
        workflow.batch("usual", 0, 10, new Counted(1), CREDITS);
        workflow.batch("same", 0, 10, new Counted(1), CREDITS, 0);
        workflow.batch("tolerant", 0, 10, new Counted(1), CREDITS, 1);
        workflow.batch("narrow", 0, 10, new Counted(1), new io.fginc.legio.batch.Batch.Credits(1, 1_000_000, 100_000));
        var keys = workflow.build().steps().stream().collect(Collectors.toMap(Workflow.Step::name, Workflow.Step::key));
        assertEquals(keys.get("usual"), keys.get("same"));
        assertEquals(4, Set.copyOf(keys.values()).size());
    }

    @Test
    void neitherTheOrderOfDeclarationNorTheIdentityOfEqualValuesCounts() {
        record Text(String first, String second, Long third, Long fourth) implements BatchTask<String> {
            @Override
            public String apply(long index, BatchInputs in) {
                return first;
            }
        }
        var one = Workflow.named("test", new FrozenCode(digest('c')));
        one.batch("a", 0, 10, new Text("EUR", "EUR", 1000L, 1000L), CREDITS);
        one.batch("b", 0, 10, new Counted(1), CREDITS);
        var other = Workflow.named("test", new FrozenCode(digest('c')));
        other.batch("b", 0, 10, new Counted(1), CREDITS);
        Long third = Long.parseLong("1000");
        other.batch("a", 0, 10, new Text("EUR", new String("EUR"), third, third), CREDITS);
        assertArrayEquals(
                one.build().definition().encode(), other.build().definition().encode());
    }

    @Test
    void anotherJvmFindsTheSameKeys(@TempDir Path tmp) throws Exception {
        var workflow = USUAL.build();
        var bytes = Files.write(tmp.resolve("workflow"), workflow.definition().encode());
        var keys = tmp.resolve("keys");
        var output = tmp.resolve("output");
        var process = new ProcessBuilder(
                        Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                        "-cp",
                        System.getProperty("java.class.path"),
                        Close.class.getName(),
                        bytes.toString(),
                        keys.toString())
                .redirectErrorStream(true)
                .redirectOutput(output.toFile())
                .start();
        try {
            assertTrue(process.waitFor(60, TimeUnit.SECONDS), "The other JVM is stuck");
        } finally {
            process.destroyForcibly();
        }
        assertEquals(0, process.exitValue(), () -> read(output));
        var expected = Close.keys(workflow);
        var found = Files.readAllLines(keys);
        assertEquals(expected, found.subList(0, expected.size()));
        assertEquals(expected, found.subList(expected.size(), found.size()));
    }

    private static String read(Path file) {
        try {
            return Files.readString(file);
        } catch (java.io.IOException failure) {
            return failure.toString();
        }
    }

    // --- refused tasks

    record Copy(Output<String, Position> from) implements DatasetTask<String, Position> {
        @Override
        public KeyedDataset<String, Position> plan(DatasetInputs in) {
            return in.dataset(from);
        }
    }

    /// Holds whatever a test gives it.
    record Holder(Object value) implements BatchTask<Long> {
        @Override
        public Long apply(long index, BatchInputs in) {
            return index;
        }
    }

    static final class Ordinary implements BatchTask<Long> {
        @Override
        public Long apply(long index, BatchInputs in) {
            return index;
        }
    }

    record Open<T>(T value) implements BatchTask<T> {
        @Override
        public T apply(long index, BatchInputs in) {
            return value;
        }
    }

    interface Listing<E> extends BatchTask<List<E>> {}

    record Listed(int size) implements Listing<double[]> {
        @Override
        public List<double[]> apply(long index, BatchInputs in) {
            return List.of(new double[size]);
        }
    }

    record ReadsLists(Output<Long, List<double[]>> lists) implements BatchTask<Long> {
        @Override
        public Long apply(long index, BatchInputs in) {
            return index;
        }
    }

    @SuppressWarnings("rawtypes")
    record RawResult(int value) implements BatchTask {
        @Override
        public Object apply(long index, BatchInputs in) {
            return value;
        }
    }

    @SuppressWarnings("rawtypes")
    record RawInput(Output from) implements BatchTask<Long> {
        @Override
        public Long apply(long index, BatchInputs in) {
            return index;
        }
    }

    record OpenInput<T>(Output<String, T> from) implements BatchTask<Long> {
        @Override
        public Long apply(long index, BatchInputs in) {
            return index;
        }
    }

    record Replaced(int value) implements BatchTask<Long> {
        @Override
        public Long apply(long index, BatchInputs in) {
            return index;
        }

        private Object writeReplace() {
            return new Holder(value);
        }
    }

    private void refuseBatch(BatchTask<?> task, String... parts) {
        assertRefused(() -> workflow.batch("step", 0, 10, task, CREDITS), "'step'", parts);
    }

    @Test
    void aTaskIsANamedRecord() {
        refuseBatch((index, in) -> index, "lambda", "named record implementing BatchTask");
        refuseBatch(new Ordinary(), "Ordinary", "named record implementing BatchTask");
        refuseBatch(null, "no task");
        assertRefused(
                () -> workflow.dataset("step", in -> in.dataset(positions)), "'step'", "implementing DatasetTask");
    }

    @Test
    void theTypeOfTheResultIsKnown() {
        refuseBatch(new Open<>(1L), "type variable", "Open");
        refuseBatch(new RawResult(1), "actual types", "RawResult");
    }

    @Test
    void theTypeOfAnInputIsKnown() {
        refuseBatch(new RawInput(positions), "component 'from'", "Output<java.lang.String, app.flow.Position>");
        refuseBatch(new OpenInput<>(positions), "component 'from'", "Output<java.lang.String, app.flow.Position>");
    }

    @Test
    void inheritedTypesAreFollowed() {
        var lists = workflow.batch("lists", 0, 10, new Listed(3), CREDITS);
        workflow.batch("reader", 0, 10, new ReadsLists(lists), CREDITS);
        assertEquals(List.of("lists"), workflow.build().steps().getLast().dependsOn());
    }

    @Test
    @SuppressWarnings({"unchecked", "rawtypes"})
    void aCastDoesNotHideAnotherType() {
        var numbers = workflow.batch("numbers", 0, 10, new Counted(1), CREDITS);
        refuseBatch(
                new Loss(1, "fx", (Output) numbers),
                "component 'positions'",
                "'numbers' gives Output<java.lang.Long, java.lang.Integer>",
                "expects Output<java.lang.String, app.flow.Position>");
    }

    @Test
    void aHandleComesFromTheSameBuilder() {
        var other = Workflow.named("other", new FrozenCode(digest('c')));
        var foreign = other.input("positions", snapshot("positions", digest('1')), String.class, Position.class);
        refuseBatch(new Loss(1, "fx", foreign), "'positions' of another workflow", "declare it with this builder");
    }

    @Test
    void aHandleIsAComponent() {
        refuseBatch(new Loss(1, "fx", null), "component 'positions'", "give it a handle");
        refuseBatch(new Holder(positions), "'positions' outside its Output components", "a component of its own");
        refuseBatch(new Holder(List.of(positions)), "'positions' outside its Output components");
    }

    record Several(List<Output<String, Position>> all) implements BatchTask<Double> {
        @Override
        public Double apply(long index, BatchInputs in) {
            return 0.0;
        }
    }

    @Test
    void aListOfHandlesIsAComponent() {
        var other = workflow.input("other", snapshot("other", digest('2')), String.class, Position.class);
        workflow.batch("several", 0, 10, new Several(List.of(positions, other)), CREDITS);
        workflow.batch("none", 0, 10, new Several(List.of()), CREDITS);
        var byName = workflow.build().steps().stream().collect(Collectors.toMap(Workflow.Step::name, step -> step));
        assertEquals(List.of("other", "positions"), byName.get("several").dependsOn());
        assertEquals(List.of(), byName.get("none").dependsOn());

        refuseBatch(new Several(null), "component 'all'", "give it a handle");
        refuseBatch(new Several(Arrays.asList(positions, null)), "component 'all'", "give it a handle");
    }

    @Test
    void parametersAreSerializableAndStable() {
        refuseBatch(new Holder(new Object()), "java.lang.Object", "Serializable");
        refuseBatch(new Replaced(1), "replaces itself");
        refuseBatch(new Holder(Set.of("a", "b")), "order", "TreeSet");
        refuseBatch(new Holder(List.of(Map.of("a", 1, "b", 2))), "order", "TreeMap");
        refuseBatch(new Holder(new Object[] {new HashMap<>(Map.of("a", 1, "b", 2))}), "java.util.HashMap");
        // Inside a class that is neither a record nor a collection.
        refuseBatch(new Holder(new Wrapper(new HashSet<>(List.of("a", "b")))), "java.util.HashSet");
        workflow.batch("tree", 0, 10, new Holder(new TreeSet<>(List.of("a", "b"))), CREDITS);
        workflow.batch("linked", 0, 10, new Holder(new LinkedHashMap<>(Map.of("a", 1, "b", 2))), CREDITS);
        workflow.batch("enums", 0, 10, new Holder(EnumSet.allOf(TimeUnit.class)), CREDITS);
        workflow.batch(
                "enum-map", 0, 10, new Holder(new EnumMap<>(Map.of(TimeUnit.DAYS, 1, TimeUnit.HOURS, 2))), CREDITS);
        workflow.batch("single", 0, 10, new Holder(Set.of("a")), CREDITS);
    }

    /// A database, and the password to reach it.
    record Table(String url, String password) implements DataSource<String, DataSource.Split>, DataSink<String> {
        @Override
        public List<DataSource.Split> splits() {
            return List.of();
        }

        @Override
        public Iterator<String> read(DataSource.Split split, Filter filter, TaskContext task) {
            return Collections.emptyIterator();
        }

        @Override
        public void write(String writeId, int partition, Iterator<? extends String> elements, TaskContext task) {}

        @Override
        public Set<Capability> requirements() {
            return Set.of();
        }

        @Override
        public Set<Capability> localRequirements() {
            return Set.of();
        }
    }

    record Reads(Table table) implements DatasetTask<String, Long> {
        @Override
        public KeyedDataset<String, Long> plan(DatasetInputs in) {
            throw new AssertionError("never planned");
        }
    }

    @Test
    void aSourceOrASinkIsNeverKeptOnDisk() {
        var table = new Table("jdbc:somewhere", "s3cret");
        String[] advice = {Table.class.getName(), "credentials", "read it as an input", "declare an export"};
        refuseBatch(new Holder(table), advice);
        refuseBatch(new Holder(List.of(table)), advice);
        assertRefused(() -> workflow.dataset("step", new Reads(table)), "'step'", advice);
        var refusal = assertThrows(IllegalArgumentException.class, () -> workflow.dataset("step", new Reads(table)));
        assertFalse(refusal.getMessage().contains("s3cret"), refusal.getMessage());
    }

    private static final class Wrapper implements java.io.Serializable {
        @SuppressWarnings("unused")
        private final Set<String> values;

        Wrapper(Set<String> values) {
            this.values = values;
        }
    }

    @Test
    void anExportOnlyNamesItsDestination() {
        var report = workflow.dataset("report", new Exposure(1, positions));
        assertRefused(
                () -> workflow.export("step", in -> null, "reporting", "daily"),
                "'step'",
                "named record implementing ExportTask");
        for (String name : List.of("", "Reporting", "a b", ".a", "a/b", "x".repeat(41))) {
            assertRefused(
                    () -> workflow.export("step", new ReportRows(report), name, "daily"),
                    "'step'",
                    "invalid destination '" + name + "'",
                    "1 to 40 lower case letters");
        }
        for (String target : List.of(" ", "x".repeat(5000))) {
            assertRefused(
                    () -> workflow.export("step", new ReportRows(report), "reporting", target),
                    "'step'",
                    "blank target or one over 4000 characters");
        }
        workflow.export("step", new ReportRows(report), "x".repeat(40), "daily");
        assertRefused(() -> workflow.dataset("step", new Copy(positions)), "'step'", "declared twice");
        assertEquals("step", workflow.build().steps().getLast().name());
    }

    @Test
    void theIdentifierOfAnExportFollowsFromTheWorkflowTheStepAndItsKey() {
        String id = ExportSteps.writeId("close", "publish", digest('1'));
        assertTrue(id.matches("wf-[0-9a-f]{32}"), id);
        assertEquals(id, ExportSteps.writeId("close", "publish", digest('1')));
        assertNotEquals(id, ExportSteps.writeId("other", "publish", digest('1')));
        assertNotEquals(id, ExportSteps.writeId("close", "other", digest('1')));
        assertNotEquals(id, ExportSteps.writeId("close", "publish", digest('2')));
    }

    // --- refused names and sizes

    @Test
    void namesAreValidAndUnique() {
        assertRefused(() -> Workflow.named("a.b", new FrozenCode(digest('c'))), "'a.b'", "letters, digits");
        assertRefused(() -> Workflow.named("", new FrozenCode(digest('c'))), "letters, digits");
        assertRefused(() -> Workflow.named("w", new FrozenCode("c")), "SHA-256");
        assertRefused(() -> workflow.batch("a/b", 0, 1, new Counted(1), CREDITS), "'a/b'", "1 to 64 letters");
        assertRefused(() -> workflow.dataset("x".repeat(65), new Copy(positions)), "1 to 64 letters");
        workflow.batch("step", 0, 1, new Counted(1), CREDITS);
        refuseBatch(new Counted(1), "declared twice", "its own name");
        assertRefused(() -> workflow.dataset("positions", new Copy(positions)), "'positions'", "declared twice");
        assertRefused(
                () -> workflow.input("step", snapshot("m", digest('1')), String.class, Long.class),
                "'step'",
                "declared twice");
    }

    @Test
    void inputsAreValid() {
        assertRefused(
                () -> workflow.input("rates", snapshot("rates", digest('1')), String.class, double.class),
                "'rates'",
                "double");
        assertRefused(
                () -> workflow.input("rates", new Snapshot("rates", "rates", 1, "?"), String.class, Long.class),
                "'rates'",
                "SHA-256");
        assertRefused(
                () -> workflow.input("rates", snapshot("m".repeat(5000), digest('1')), String.class, Long.class),
                "'rates'",
                "4000");
    }

    @Test
    void sizesAreBounded() {
        assertRefused(() -> workflow.batch("step", -1, 10, new Counted(1), CREDITS), "'step'", "0 <= fromInclusive");
        assertRefused(() -> workflow.batch("step", 10, 10, new Counted(1), CREDITS), "'step'", "0 <= fromInclusive");
        assertRefused(() -> workflow.batch("step", 0, 10, new Counted(1), CREDITS, -1), "'step'", "give 0 to 9");
        assertRefused(() -> workflow.batch("step", 0, 10, new Counted(1), CREDITS, 10), "'step'", "give 0 to 9");
        refuseBatch(new Holder(new byte[Definition.MAX_TASK_BYTES]), "bytes of parameters", "freeze it");
        assertRefused(workflow::build, "'test' has no step");
        for (int i = 0; i < 17; i++) workflow.batch("step-" + i, 0, 1, new Holder(new byte[1_000_000]), CREDITS);
        assertRefused(workflow::build, "over the limit", "read them as inputs");
    }

    private static void assertRefused(Executable action, String first, String... parts) {
        String message = assertThrows(IllegalArgumentException.class, action).getMessage();
        assertTrue(message.contains(first), message);
        for (String part : parts) assertTrue(message.contains(part), message);
    }

    @Test
    void parametersAreCopiedWhenTheStepIsDeclared() {
        var values = new java.util.ArrayList<>(List.of(1));
        workflow.batch("before", 0, 1, new Holder(values), CREDITS);
        values.add(2);
        workflow.batch("after", 0, 1, new Holder(values), CREDITS);
        var steps = workflow.build().steps();
        assertNotEquals(steps.getFirst().key(), steps.get(1).key());
        assertEquals(
                "exposure",
                workflow.dataset("exposure", new Exposure(1, positions)).name());
    }
}
