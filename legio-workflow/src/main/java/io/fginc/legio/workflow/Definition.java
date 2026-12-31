package io.fginc.legio.workflow;

import io.fginc.legio.MemberContext;
import io.fginc.legio.batch.Batch;
import io.fginc.legio.batch.Snapshot;
import io.fginc.legio.engine.Codec;
import io.fginc.legio.engine.Fields;
import io.fginc.legio.spi.BoundedInput;
import io.fginc.legio.workflow.Workflow.Kind;
import java.io.DataInput;
import java.io.DataOutput;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

/// The durable form of a workflow. Creating one, by the builder or by [#decode], checks its names, its
/// sizes and its graph without loading any class of the application. [#verify] then checks the tasks with
/// the frozen classes: call it before trusting decoded bytes.
///
/// @param id identifier of the workflow
/// @param code SHA-256 of the frozen code, in hexadecimal
/// @param nodes inputs and steps, sorted here: each one after those it depends on, then by name. Two builders
///     that declare the same steps in another order give the same bytes
record Definition(String id, String code, List<Node> nodes) {
    private static final int MAGIC = 0x4c47574b;
    private static final int VERSION = 1;
    /// Separates these keys from any other SHA-256, and from those of a later derivation.
    private static final String KEYS = "legio-workflow-step/1";

    static final int MAX_NODES = 1_000;
    static final int MAX_TASK_BYTES = 1024 * 1024;
    static final int MAX_BYTES = 16 * 1024 * 1024;
    private static final int MAX_TEXT = 4_000;

    /// Together below the 200 characters of a durable batch, with room for `.` and a part of the step key.
    private static final Pattern ID = Pattern.compile("[A-Za-z0-9_-]{1,100}");

    private static final Pattern NAME = Pattern.compile("[A-Za-z0-9_-]{1,64}");
    private static final Pattern DIGEST = Pattern.compile("[0-9a-f]{64}");

    sealed interface Node {
        String name();

        Kind kind();

        /// Names of the nodes it reads, sorted.
        List<String> dependsOn();
    }

    /// @param key name of the class of the keys, as [Types#name] gives it
    /// @param value name of the class of the values
    record Input(String name, Snapshot snapshot, String key, String value) implements Node {
        Input {
            checkedName(name);
            checkedDigest("Input '" + name + "'", snapshot.digest());
            for (String text : List.of(snapshot.name(), snapshot.map(), key, value)) {
                if (text.isBlank() || text.length() > MAX_TEXT) {
                    throw refused(name, "has a blank name or one over " + MAX_TEXT + " characters: shorten it");
                }
            }
        }

        @Override
        public Kind kind() {
            return Kind.INPUT;
        }

        @Override
        public List<String> dependsOn() {
            return List.of();
        }
    }

    /// A node that computes.
    sealed interface Task extends Node {
        /// The record, serialized.
        byte[] task();
    }

    record BatchStep(
            String name,
            byte[] task,
            List<String> dependsOn,
            long fromInclusive,
            long toExclusive,
            long toleratedFailures,
            Batch.Credits credits)
            implements Task {
        BatchStep {
            dependsOn = checkedTask(name, task, dependsOn);
            if (fromInclusive < 0 || fromInclusive >= toExclusive) {
                throw refused(
                        name,
                        "covers " + fromInclusive + " to " + toExclusive + ": give 0 <= fromInclusive < toExclusive");
            }
            long indices = toExclusive - fromInclusive;
            if (toleratedFailures < 0 || toleratedFailures >= indices) {
                throw refused(
                        name,
                        "tolerates " + toleratedFailures + " failures out of " + indices + " indices: give 0 to "
                                + (indices - 1));
            }
        }

        @Override
        public Kind kind() {
            return Kind.BATCH;
        }
    }

    record DatasetStep(String name, byte[] task, List<String> dependsOn) implements Task {
        DatasetStep {
            dependsOn = checkedTask(name, task, dependsOn);
        }

        @Override
        public Kind kind() {
            return Kind.DATASET;
        }
    }

    /// A step that nothing reads.
    ///
    /// @param destination name of an [ExportDestination]
    /// @param target what it receives as it is
    record ExportStep(String name, byte[] task, List<String> dependsOn, String destination, String target)
            implements Task {
        ExportStep {
            dependsOn = checkedTask(name, task, dependsOn);
            if (!Destinations.valid(destination)) {
                throw refused(
                        name,
                        "has the invalid destination " + quoted(destination)
                                + ": use 1 to 40 lower case letters, digits, '.', '_' or '-'");
            }
            if (target.isBlank() || target.length() > MAX_TEXT) {
                throw refused(name, "has a blank target or one over " + MAX_TEXT + " characters: shorten it");
            }
        }

        @Override
        public Kind kind() {
            return Kind.EXPORT;
        }
    }

    Definition {
        checkedId(id);
        checkedDigest("The frozen code", code);
        if (nodes.size() > MAX_NODES) throw tooManyNodes(id, nodes.size());
        if (nodes.stream().noneMatch(Task.class::isInstance)) {
            throw new IllegalArgumentException(
                    "Workflow '" + id + "' has no step: declare a batch, a dataset or an export");
        }
        nodes = sorted(nodes);
    }

    boolean needsDatasets() {
        return nodes.stream().anyMatch(node -> node instanceof DatasetStep || node instanceof ExportStep);
    }

    /// Names of the destinations of its exports.
    Set<String> destinations() {
        var names = new TreeSet<String>();
        for (var node : nodes) if (node instanceof ExportStep export) names.add(export.destination());
        return names;
    }

    // --- refusals

    static IllegalArgumentException refused(String node, String what) {
        return new IllegalArgumentException("'" + node + "' " + what);
    }

    static IllegalArgumentException duplicate(String name) {
        return refused(name, "is declared twice: give each input and each step its own name");
    }

    private static IllegalArgumentException tooManyNodes(String id, int nodes) {
        return new IllegalArgumentException("Workflow '" + id + "' has " + nodes
                + " inputs and steps, over the limit of " + MAX_NODES + ": group some of them");
    }

    static String checkedId(String id) {
        if (!ID.matcher(id).matches()) {
            throw new IllegalArgumentException(
                    "Invalid workflow identifier " + quoted(id) + ": use 1 to 100 letters, digits, '_' or '-'");
        }
        return id;
    }

    static String checkedName(String name) {
        if (!NAME.matcher(name).matches()) {
            throw new IllegalArgumentException(
                    "Invalid step or input name " + quoted(name) + ": use 1 to 64 letters, digits, '_' or '-'");
        }
        return name;
    }

    private static String quoted(String text) {
        return "'" + (text.length() > 100 ? text.substring(0, 100) + "…" : text) + "'";
    }

    static String checkedDigest(String what, String digest) {
        if (!DIGEST.matcher(digest).matches()) {
            throw new IllegalArgumentException(what + " has no valid SHA-256: take the one DurableBatches returned");
        }
        return digest;
    }

    private static List<String> checkedTask(String name, byte[] task, List<String> dependsOn) {
        checkedName(name);
        if (task.length > MAX_TASK_BYTES) {
            throw refused(
                    name,
                    "has " + task.length + " bytes of parameters, over the limit of " + MAX_TASK_BYTES
                            + ": put the data in a map, freeze it and read it as an input");
        }
        return List.copyOf(new TreeSet<>(dependsOn));
    }

    // --- graph

    /// Repeatedly takes the first name, in alphabetical order, whose dependencies are all taken.
    private static List<Node> sorted(List<Node> nodes) {
        var waiting = new TreeMap<String, Node>();
        for (var node : nodes) if (waiting.put(node.name(), node) != null) throw duplicate(node.name());
        var missing = new HashMap<String, Integer>();
        var readers = new HashMap<String, List<String>>();
        var ready = new TreeSet<String>();
        for (var node : waiting.values()) {
            for (String upstream : node.dependsOn()) {
                if (!waiting.containsKey(upstream)) throw unknown(node.name(), upstream);
                readers.computeIfAbsent(upstream, name -> new ArrayList<>()).add(node.name());
            }
            missing.put(node.name(), node.dependsOn().size());
            if (node.dependsOn().isEmpty()) ready.add(node.name());
        }
        var sorted = new ArrayList<Node>();
        while (!ready.isEmpty()) {
            String name = ready.pollFirst();
            sorted.add(waiting.remove(name));
            for (String reader : readers.getOrDefault(name, List.of())) {
                if (missing.merge(reader, -1, Integer::sum) == 0) ready.add(reader);
            }
        }
        if (!waiting.isEmpty()) throw cycle(waiting);
        return List.copyOf(sorted);
    }

    static IllegalArgumentException unknown(String node, String upstream) {
        return refused(
                node,
                "reads " + quoted(String.valueOf(upstream)) + ", which this workflow does not declare before it:"
                        + " declare that input or step, or read another one");
    }

    /// Every node left waits for another one left, so going upstream ends up going round.
    private static IllegalArgumentException cycle(Map<String, Node> waiting) {
        var path = new LinkedHashSet<String>();
        String name = waiting.keySet().iterator().next();
        while (path.add(name)) {
            name = waiting.get(name).dependsOn().stream()
                    .filter(waiting::containsKey)
                    .findFirst()
                    .orElseThrow();
        }
        String start = name;
        var round =
                path.stream().dropWhile(step -> !step.equals(start)).collect(Collectors.toCollection(ArrayList::new));
        round.add(start);
        return refused(
                start, "waits for itself (" + String.join(" reads ", round) + "): remove one of these dependencies");
    }

    // --- keys

    /// Key of each node, by name.
    Map<String, String> keys() {
        var keys = new HashMap<String, String>();
        for (var node : nodes) {
            byte[] content = Codec.encode(out -> {
                out.writeUTF(KEYS);
                switch (node) {
                    // Neither the names nor the declared classes change what the steps read.
                    case Input input -> {
                        out.writeByte(1);
                        out.writeUTF(input.snapshot().digest());
                    }
                    case BatchStep step -> {
                        out.writeByte(2);
                        out.writeUTF(code);
                        writeBatch(out, step);
                    }
                    case DatasetStep step -> {
                        out.writeByte(3);
                        out.writeUTF(code);
                        Fields.writeBytes(out, step.task());
                    }
                    case ExportStep step -> {
                        out.writeByte(4);
                        out.writeUTF(code);
                        writeExport(out, step);
                    }
                }
                for (String upstream : node.dependsOn()) out.writeUTF(keys.get(upstream));
            });
            keys.put(node.name(), sha256(content));
        }
        return keys;
    }

    static String sha256(byte[] content) {
        try {
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(content));
        } catch (NoSuchAlgorithmException impossible) {
            throw new AssertionError(impossible);
        }
    }

    // --- bytes

    /// @throws IllegalArgumentException over [#MAX_BYTES]
    byte[] encode() {
        byte[] bytes = Codec.encode(out -> {
            out.writeInt(MAGIC);
            out.writeInt(VERSION);
            out.writeUTF(id);
            out.writeUTF(code);
            out.writeInt(nodes.size());
            for (var node : nodes) write(out, node);
        });
        if (bytes.length > MAX_BYTES) throw tooLarge(bytes.length);
        return bytes;
    }

    private static IllegalArgumentException tooLarge(int bytes) {
        return new IllegalArgumentException("The workflow takes " + bytes + " bytes, over the limit of " + MAX_BYTES
                + ": put the large parameters in maps, freeze them and read them as inputs");
    }

    private static void write(DataOutput out, Node node) throws IOException {
        switch (node) {
            case Input input -> {
                out.writeByte(1);
                out.writeUTF(input.name());
                out.writeUTF(input.snapshot().name());
                out.writeUTF(input.snapshot().map());
                out.writeLong(input.snapshot().entries());
                out.writeUTF(input.snapshot().digest());
                out.writeUTF(input.key());
                out.writeUTF(input.value());
            }
            case BatchStep step -> {
                out.writeByte(2);
                out.writeUTF(step.name());
                writeDependencies(out, step);
                writeBatch(out, step);
            }
            case DatasetStep step -> {
                out.writeByte(3);
                out.writeUTF(step.name());
                writeDependencies(out, step);
                Fields.writeBytes(out, step.task());
            }
            case ExportStep step -> {
                out.writeByte(4);
                out.writeUTF(step.name());
                writeDependencies(out, step);
                writeExport(out, step);
            }
        }
    }

    private static void writeDependencies(DataOutput out, Node node) throws IOException {
        out.writeInt(node.dependsOn().size());
        for (String upstream : node.dependsOn()) out.writeUTF(upstream);
    }

    private static void writeBatch(DataOutput out, BatchStep step) throws IOException {
        Fields.writeBytes(out, step.task());
        out.writeLong(step.fromInclusive());
        out.writeLong(step.toExclusive());
        out.writeLong(step.toleratedFailures());
        out.writeInt(step.credits().maxPackets());
        out.writeLong(step.credits().maxBytes());
        out.writeInt(step.credits().maxReplyBytes());
    }

    private static void writeExport(DataOutput out, ExportStep step) throws IOException {
        Fields.writeBytes(out, step.task());
        out.writeUTF(step.destination());
        out.writeUTF(step.target());
    }

    /// Reads the bytes of [#encode] and checks what does not need the classes of the application.
    ///
    /// @throws IllegalArgumentException if the bytes are not a workflow of this version, or an invalid one
    static Definition decode(byte[] bytes) {
        if (bytes.length > MAX_BYTES) throw tooLarge(bytes.length);
        try {
            return Codec.decodeExact(bytes, Definition::read);
        } catch (UncheckedIOException malformed) {
            throw new IllegalArgumentException(
                    "Not a readable workflow: " + malformed.getCause().getMessage(), malformed);
        }
    }

    private static Definition read(DataInput in) throws IOException {
        if (in.readInt() != MAGIC) throw new IOException("these bytes are something else");
        int version = in.readInt();
        if (version != VERSION) throw new IOException("format " + version + ", this member reads format " + VERSION);
        String id = in.readUTF();
        String code = in.readUTF();
        int count = BoundedInput.count(in, 1);
        if (count > MAX_NODES) throw tooManyNodes(checkedId(id), count);
        var nodes = new ArrayList<Node>();
        for (int i = 0; i < count; i++) nodes.add(readNode(in));
        return new Definition(id, code, nodes);
    }

    private static Node readNode(DataInput in) throws IOException {
        int kind = in.readByte();
        String name = checkedName(in.readUTF());
        return switch (kind) {
            case 1 -> {
                String snapshot = in.readUTF();
                String map = in.readUTF();
                long entries = in.readLong();
                String digest = in.readUTF();
                yield new Input(
                        name,
                        valid(name, () -> new Snapshot(snapshot, map, entries, digest)),
                        in.readUTF(),
                        in.readUTF());
            }
            case 2 -> {
                var dependsOn = readDependencies(in);
                byte[] task = readTask(in);
                long from = in.readLong();
                long to = in.readLong();
                long tolerated = in.readLong();
                int packets = in.readInt();
                long bytes = in.readLong();
                int reply = in.readInt();
                yield new BatchStep(
                        name,
                        task,
                        dependsOn,
                        from,
                        to,
                        tolerated,
                        valid(name, () -> new Batch.Credits(packets, bytes, reply)));
            }
            case 3 -> {
                var dependsOn = readDependencies(in);
                yield new DatasetStep(name, readTask(in), dependsOn);
            }
            case 4 -> {
                var dependsOn = readDependencies(in);
                yield new ExportStep(name, readTask(in), dependsOn, in.readUTF(), in.readUTF());
            }
            default -> throw new IOException("'" + name + "' has the unknown kind " + kind);
        };
    }

    private static <T> T valid(String name, java.util.function.Supplier<T> value) {
        try {
            return value.get();
        } catch (IllegalArgumentException invalid) {
            throw refused(name, "is invalid: " + invalid.getMessage());
        }
    }

    private static List<String> readDependencies(DataInput in) throws IOException {
        var names = new ArrayList<String>();
        for (int i = BoundedInput.count(in, 2); i > 0; i--) names.add(in.readUTF());
        return names;
    }

    private static byte[] readTask(DataInput in) throws IOException {
        byte[] task = Fields.readBytes(in);
        if (task == null) throw new IOException("a step has no task");
        return task;
    }

    // --- tasks

    /// Checks the tasks with the classes that will run them: each one is a record of the right kind, reads
    /// exactly the declared dependencies, and expects the types they give. The parameters go through the
    /// serialization filter of the member, so a class it does not allow is never instantiated.
    ///
    /// @param member gives the filter
    /// @param classes loads the classes of the tasks and shares those of this module with the member
    /// @throws IllegalArgumentException naming the step refused
    void verify(MemberContext member, ClassLoader classes) {
        // An export gives nothing, so a step that names one is refused as if it did not exist.
        var outputs = new HashMap<String, Types.Entry>();
        for (var node : nodes) {
            outputs.put(
                    node.name(),
                    switch (node) {
                        case Input input -> new Types.Entry(input.key(), input.value());
                        case Task step -> Tasks.verify(member, classes, step, outputs);
                    });
        }
    }
}
