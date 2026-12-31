package io.fginc.legio.workflow;

import static io.fginc.legio.workflow.Close.CREDITS;
import static io.fginc.legio.workflow.Close.USUAL;
import static io.fginc.legio.workflow.Close.digest;
import static io.fginc.legio.workflow.Close.snapshot;
import static org.junit.jupiter.api.Assertions.*;

import app.flow.Counted;
import app.flow.Exposure;
import app.flow.Position;
import app.flow.ReportRows;
import io.fginc.legio.LegioNode;
import io.fginc.legio.MemberContext;
import io.fginc.legio.batch.FrozenCode;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import java.util.function.UnaryOperator;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;

/// The checks made again on a definition read from bytes.
class DefinitionTest {
    private static final ClassLoader CLASSES = DefinitionTest.class.getClassLoader();
    private static LegioNode node;
    private static MemberContext member;

    @BeforeAll
    static void start() throws Exception {
        node = Close.member("app.flow.*");
        member = MemberContext.of(node);
    }

    @AfterAll
    static void stop() {
        node.close();
    }

    @Test
    void aDecodedWorkflowIsTheSame() {
        var built = USUAL.build();
        byte[] bytes = built.definition().encode();
        var decoded = Definition.decode(bytes);
        assertArrayEquals(bytes, decoded.encode());
        assertEquals(built.steps(), new Workflow(decoded).steps());
        decoded.verify(member, CLASSES);
    }

    /// Defines the classes of `app` again, as the loader of the frozen code does.
    private static final class Frozen extends ClassLoader {
        private final List<String> defined = new ArrayList<>();

        Frozen() {
            super(CLASSES);
        }

        @Override
        protected Class<?> loadClass(String name, boolean resolve) throws ClassNotFoundException {
            if (!name.startsWith("app.")) return super.loadClass(name, resolve);
            synchronized (getClassLoadingLock(name)) {
                Class<?> known = findLoadedClass(name);
                if (known != null) return known;
                try (InputStream in = getResourceAsStream(name.replace('.', '/') + ".class")) {
                    byte[] bytes = in.readAllBytes();
                    defined.add(name);
                    return defineClass(name, bytes, 0, bytes.length);
                } catch (IOException failure) {
                    throw new ClassNotFoundException(name, failure);
                }
            }
        }
    }

    @Test
    void tasksAreReadWithTheFrozenClasses() {
        var frozen = new Frozen();
        Definition.decode(USUAL.build().definition().encode()).verify(member, frozen);
        assertTrue(frozen.defined.contains("app.flow.Loss"), frozen.defined.toString());
        assertTrue(frozen.defined.contains("app.flow.Report"), frozen.defined.toString());
    }

    @Test
    void aClassMissingFromTheFrozenCodeIsRefused() {
        var empty = new ClassLoader(CLASSES) {
            @Override
            protected Class<?> loadClass(String name, boolean resolve) throws ClassNotFoundException {
                if (name.startsWith("app.")) throw new ClassNotFoundException(name);
                return super.loadClass(name, resolve);
            }
        };
        var definition = USUAL.build().definition();
        assertRefused(() -> definition.verify(member, empty), "'exposure'", "app.flow.Exposure", "add its JAR");
    }

    @Test
    void aClassTheFilterRefusesIsNeverInstantiated() throws Exception {
        var workflow = Workflow.named("test", new FrozenCode(digest('c')));
        workflow.batch("step", 0, 10, new Counted(1), CREDITS);
        var definition = Definition.decode(workflow.build().definition().encode());
        int created = Counted.CREATED.get();
        try (var strict = Close.member("app.other.*")) {
            assertRefused(
                    () -> definition.verify(MemberContext.of(strict), CLASSES),
                    "'step'",
                    "app.flow.Counted is not allowed");
        }
        assertEquals(created, Counted.CREATED.get());
        definition.verify(member, CLASSES);
        assertEquals(created + 1, Counted.CREATED.get());
    }

    // --- forged graphs

    /// `xx` is an input, `aa` reads it, `bb` reads `aa`. Names have the same length, to swap them in the bytes.
    private static byte[] chain() {
        var workflow = Workflow.named("test", new FrozenCode(digest('c')));
        var input = workflow.input("xx", snapshot("positions", digest('1')), String.class, Position.class);
        var first = workflow.dataset("aa", new WorkflowTest.Copy(input));
        workflow.dataset("bb", new WorkflowTest.Copy(first));
        return workflow.build().definition().encode();
    }

    /// Replaces the occurrence of a name, counted from 0.
    private static byte[] forge(byte[] bytes, String name, int occurrence, String other) {
        String text = new String(bytes, StandardCharsets.ISO_8859_1);
        int at = -1;
        for (int i = 0; i <= occurrence; i++) {
            at = text.indexOf("\0\2" + name, at + 1);
            assertTrue(at >= 0, name);
        }
        byte[] forged = bytes.clone();
        System.arraycopy(other.getBytes(StandardCharsets.ISO_8859_1), 0, forged, at + 2, 2);
        return forged;
    }

    @Test
    void aForgedCycleIsRefused() {
        // The dependency of `aa`, after the name of the input itself.
        assertRefused(
                () -> Definition.decode(forge(chain(), "xx", 1, "bb")),
                "'aa'",
                "aa reads bb reads aa",
                "remove one of these dependencies");
        assertRefused(() -> Definition.decode(forge(chain(), "xx", 1, "aa")), "'aa'", "aa reads aa");
    }

    @Test
    void aForgedNameIsRefused() {
        assertRefused(() -> Definition.decode(forge(chain(), "xx", 1, "zz")), "'aa' reads 'zz'", "does not declare");
        assertRefused(() -> Definition.decode(forge(chain(), "bb", 0, "aa")), "'aa'", "declared twice");
        assertRefused(() -> Definition.decode(forge(chain(), "bb", 0, "a/")), "'a/'", "letters, digits");
    }

    @Test
    void aTaskReadsWhatTheDefinitionDeclares() {
        var valid = Definition.decode(chain());
        var bb = (Definition.DatasetStep) valid.nodes().getLast();
        var other = with(valid, bb, new Definition.DatasetStep("bb", bb.task(), List.of("xx")));
        assertRefused(() -> other.verify(member, CLASSES), "'bb'", "depends on [xx]", "reads [aa]");
        var more = with(valid, bb, new Definition.DatasetStep("bb", bb.task(), List.of("aa", "xx")));
        assertRefused(() -> more.verify(member, CLASSES), "'bb'", "depends on [aa, xx]", "reads [aa]");
    }

    /// A definition where `other` takes the place of `node`, read back from its bytes.
    private static Definition with(Definition definition, Definition.Node node, Definition.Node other) {
        var nodes = new ArrayList<>(definition.nodes());
        nodes.replaceAll(each -> each == node ? other : each);
        return Definition.decode(new Definition(definition.id(), definition.code(), nodes).encode());
    }

    @Test
    void aTaskThatReadsAnUndeclaredStepIsRefused() {
        var valid = Definition.decode(chain());
        // The handle of `aa` now names a step that comes after it.
        var aa = (Definition.DatasetStep) valid.nodes().get(1);
        var forged = with(valid, aa, new Definition.DatasetStep("aa", forge(aa.task(), "xx", 0, "bb"), aa.dependsOn()));
        assertRefused(() -> forged.verify(member, CLASSES), "'aa' reads 'bb'", "declare that input or step");
    }

    @Test
    void nothingReadsAnExport() {
        var workflow = Workflow.named("test", new FrozenCode(digest('c')));
        var input = workflow.input("xx", snapshot("positions", digest('1')), String.class, Position.class);
        var first = workflow.dataset("aa", new Exposure(1, input));
        workflow.export("bb", new ReportRows(first), "reporting", "daily");
        workflow.dataset("cc", new WorkflowTest.Copy(input));
        var valid = Definition.decode(workflow.build().definition().encode());
        valid.verify(member, CLASSES);
        var cc = (Definition.DatasetStep) valid.nodes().getLast();
        var forged = with(valid, cc, new Definition.DatasetStep("cc", forge(cc.task(), "xx", 0, "bb"), List.of("bb")));
        assertRefused(() -> forged.verify(member, CLASSES), "'cc' reads 'bb'", "does not declare");
        // Neither the task of another kind.
        var bb = (Definition.ExportStep) valid.nodes().get(2);
        var other = with(
                valid, bb, new Definition.ExportStep("bb", cc.task(), cc.dependsOn(), bb.destination(), bb.target()));
        assertRefused(() -> other.verify(member, CLASSES), "'bb'", "named record implementing ExportTask");
    }

    // --- forged types and tasks

    @Test
    void anEdgeWithAnotherTypeIsRefused() {
        var valid = Definition.decode(chain());
        var input = (Definition.Input) valid.nodes().getFirst();
        var forged = with(valid, input, new Definition.Input("xx", input.snapshot(), input.key(), "java.lang.Long"));
        assertRefused(
                () -> forged.verify(member, CLASSES),
                "'aa' expects Output<java.lang.String, app.flow.Position>",
                "'xx' gives Output<java.lang.String, java.lang.Long>");
    }

    private void assertTaskRefused(java.io.Serializable task, String... parts) {
        var valid = Definition.decode(chain());
        var bb = (Definition.DatasetStep) valid.nodes().getLast();
        var forged = with(valid, bb, new Definition.DatasetStep("bb", MemberContext.encodeTask(task), bb.dependsOn()));
        assertRefused(() -> forged.verify(member, CLASSES), "'bb'", parts);
    }

    @Test
    void aForgedTaskIsRefused() {
        DatasetTask<String, Position> lambda = in -> null;
        assertTaskRefused(lambda, "lambda", "named record implementing DatasetTask");
        assertTaskRefused("text", "java.lang.String", "named record implementing DatasetTask");
        assertTaskRefused(new Counted(1), "app.flow.Counted", "named record implementing DatasetTask");
        assertTaskRefused(null, "no task");
        assertTaskRefused(new OpenDataset<>(new Output<>("aa", null)), "component 'from'");
        assertTaskRefused(
                new WorkflowTest.Reads(new WorkflowTest.Table("jdbc:somewhere", "s3cret")),
                "cannot be read",
                "credentials");
        assertTaskRefused(new Exposure(1, null), "component 'positions'", "give it a handle");
        assertTaskRefused(new Exposure(1, new Output<>(null, null)), "reads 'null'");
    }

    record OpenDataset<T>(Output<String, T> from) implements DatasetTask<String, T> {
        @Override
        public io.fginc.legio.dataset.api.KeyedDataset<String, T> plan(DatasetInputs in) {
            return in.dataset(from);
        }
    }

    // --- damaged bytes

    @Test
    void otherBytesAreRefused() {
        byte[] bytes = USUAL.build().definition().encode();
        assertRefused(() -> Definition.decode(new byte[0]), "Not a readable workflow");
        assertRefused(() -> Definition.decode(new byte[100]), "something else");
        assertRefused(() -> Definition.decode(new byte[Definition.MAX_BYTES + 1]), "over the limit");
        assertRefused(
                () -> Definition.decode(changed(bytes, copy -> {
                    copy[7] = 2;
                    return copy;
                })),
                "format 2",
                "reads format 1");
        assertRefused(() -> Definition.decode(java.util.Arrays.copyOf(bytes, bytes.length + 1)), "trailing");
        for (int length = 0; length < bytes.length; length += 7) {
            byte[] cut = java.util.Arrays.copyOf(bytes, length);
            assertThrows(IllegalArgumentException.class, () -> Definition.decode(cut));
        }
    }

    /// A damaged definition is refused or stays a valid one, whatever the byte.
    @Test
    void aDamagedByteNeverFailsOtherwise() {
        byte[] bytes = USUAL.build().definition().encode();
        var random = new Random(13);
        int refused = 0;
        for (int i = 0; i < 3_000; i++) {
            int at = random.nextInt(bytes.length);
            byte value = (byte) random.nextInt(256);
            try {
                Definition.decode(changed(bytes, copy -> {
                            copy[at] = value;
                            return copy;
                        }))
                        .verify(member, CLASSES);
            } catch (IllegalArgumentException expected) {
                refused++;
            }
        }
        assertTrue(refused > 1_000, refused + " refusals");
    }

    private static byte[] changed(byte[] bytes, UnaryOperator<byte[]> change) {
        return change.apply(bytes.clone());
    }

    private static void assertRefused(Executable action, String first, String... parts) {
        String message = assertThrows(IllegalArgumentException.class, action).getMessage();
        assertTrue(message.contains(first), message);
        for (String part : parts) assertTrue(message.contains(part), message);
    }
}
