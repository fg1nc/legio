package io.fginc.legio.dataset.api;

import io.fginc.legio.engine.Codec;
import io.fginc.legio.engine.Fields;
import io.fginc.legio.spi.BoundedInput;
import io.fginc.legio.spi.ServiceDirectory.Capability;
import java.io.DataInput;
import java.io.DataOutput;
import java.io.IOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

/**
 * What a job computes, as the engine runs it: stages, each after the stages whose shuffles it
 * reads, the last one producing the job's result. A stage reads its inputs partition by partition
 * and hands them to its pipeline, opaque bytes that only the {@link DatasetRuntime} understands.
 *
 * <p>A stage has one task per partition. Task {@code p} reads partition {@code p} of every input:
 * all the inputs of a stage have its number of partitions.
 *
 * @param stages in an order where a stage comes after the stages it reads from
 * @param explanations planner descriptions in stage order, empty if unavailable
 * @param pureFunctions true only when the caller declares the job safe for speculative execution
 */
public record JobPlan(List<Stage> stages, List<String> explanations, boolean pureFunctions) {
    public JobPlan(List<Stage> stages, List<String> explanations) {
        this(stages, explanations, false);
    }

    public JobPlan(List<Stage> stages) {
        this(stages, List.of());
    }

    public JobPlan {
        stages = List.copyOf(stages);
        if (!explanations.isEmpty() && explanations.size() != stages.size()) {
            throw new IllegalArgumentException("Expected one description per stage");
        }
        // Keep monitoring data bounded, including for a long chain of fused operators.
        explanations = explanations.stream()
                .map(s -> s.length() > 2048 ? s.substring(0, 2047) + "…" : s)
                .toList();
        if (stages.isEmpty()) {
            throw new IllegalArgumentException("A job has at least one stage");
        }
        Map<Integer, Stage> writers = new HashMap<>();
        for (int i = 0; i < stages.size(); i++) {
            Stage stage = stages.get(i);
            if (stage.id() != i) {
                throw new IllegalArgumentException("Stage " + i + " has id " + stage.id());
            }
            for (Input input : stage.inputs()) {
                if (input instanceof ShuffleInput(int shuffle)) {
                    Stage writer = writers.get(shuffle);
                    if (writer == null) {
                        throw new IllegalArgumentException(
                                "Stage " + i + " reads shuffle " + shuffle + " before a stage writes it");
                    }
                    int written =
                            ((ShuffleOutput) writer.output()).partitioning().partitions();
                    if (written != stage.partitions()) {
                        throw new IllegalArgumentException("Stage " + i + " has " + stage.partitions()
                                + " partitions but reads shuffle " + shuffle + " of " + written);
                    }
                }
                if (input instanceof BroadcastInput(int shuffle, long maxBytes)) {
                    Stage writer = writers.get(shuffle);
                    if (writer == null
                            || ((ShuffleOutput) writer.output()).partitioning().partitions() != 1) {
                        throw new IllegalArgumentException("Stage " + i + " reads all of shuffle " + shuffle
                                + ", which no stage before it writes in one partition");
                    }
                }
            }
            if (stage.output() instanceof ShuffleOutput out && writers.put(out.shuffle(), stage) != null) {
                throw new IllegalArgumentException("Shuffle " + out.shuffle() + " written twice");
            }
            boolean last = i == stages.size() - 1;
            if (last != (stage.output() instanceof ResultOutput)) {
                throw new IllegalArgumentException("Only the last stage produces the result");
            }
        }
    }

    /** The stage that writes {@code shuffle}. */
    public Stage writerOf(int shuffle) {
        for (Stage stage : stages) {
            if (stage.output() instanceof ShuffleOutput out && out.shuffle() == shuffle) {
                return stage;
            }
        }
        throw new IllegalArgumentException("No stage writes shuffle " + shuffle);
    }

    /** The stage that produces the job's result. */
    public Stage resultStage() {
        return stages.getLast();
    }

    /**
     * One step of a job: reads its inputs, runs its pipeline, writes a shuffle or the result.
     *
     * @param partitions number of tasks, and of partitions of each input
     * @param requirements services and connectors required together on each executor
     * @param pipeline   the code of the stage, for the {@link DatasetRuntime}
     */
    public record Stage(
            int id, int partitions, List<Input> inputs, Output output, byte[] pipeline, Set<Capability> requirements) {
        public Stage(int id, int partitions, List<Input> inputs, Output output, byte[] pipeline) {
            this(id, partitions, inputs, output, pipeline, Set.of());
        }

        public Stage {
            requirements = Set.copyOf(requirements);
            inputs = List.copyOf(inputs);
            Objects.requireNonNull(output, "output");
            Objects.requireNonNull(pipeline, "pipeline");
            if (partitions < 1 || inputs.isEmpty()) {
                throw new IllegalArgumentException("A stage has at least one partition and one input");
            }
        }

        /**
         * This stage as a task computing {@code computed} needs it: the slices of the other partitions
         * are left empty, so that a task does not carry every partition's records.
         */
        public Stage forPartitions(int[] computed) {
            if (inputs.stream().noneMatch(SliceInput.class::isInstance)) {
                return this;
            }
            List<Input> trimmed = new ArrayList<>(inputs.size());
            for (Input input : inputs) {
                if (input instanceof SliceInput(List<List<byte[]>> slices)) {
                    List<List<byte[]>> kept = new ArrayList<>(slices.size());
                    for (int p = 0; p < slices.size(); p++) {
                        kept.add(List.of());
                    }
                    for (int p : computed) {
                        if (p >= 0 && p < slices.size()) {
                            kept.set(p, slices.get(p));
                        }
                    }
                    trimmed.add(new SliceInput(kept));
                } else {
                    trimmed.add(input);
                }
            }
            return new Stage(id, partitions, trimmed, output, pipeline, requirements);
        }

        /** The shuffles this stage reads a partition of. */
        public List<Integer> shufflesRead() {
            List<Integer> read = new ArrayList<>();
            for (Input input : inputs) {
                if (input instanceof ShuffleInput(int shuffle)) {
                    read.add(shuffle);
                }
            }
            return read;
        }

        /** The shuffles this stage reads whole in each task. */
        public List<BroadcastInput> broadcastsRead() {
            return inputs.stream()
                    .filter(BroadcastInput.class::isInstance)
                    .map(BroadcastInput.class::cast)
                    .toList();
        }

        /** Whether a task must run on the primary of its partition: it reads map entries from memory. */
        public boolean readsMaps() {
            return inputs.stream().anyMatch(MapInput.class::isInstance);
        }
    }

    /** Where a stage reads its records. */
    public sealed interface Input permits MapInput, SliceInput, ShuffleInput, BroadcastInput {}

    /**
     * The live entries of a map: partition {@code p} is the cluster's partition {@code p}, read on its
     * primary. Records are (key, value).
     *
     * @param keys the stored keys read, the others being left alone; {@code null} for every entry
     */
    public record MapInput(String map, List<byte[]> keys) implements Input {
        public MapInput {
            keys = keys == null ? null : List.copyOf(keys);
        }

        /** Every entry of {@code map}. */
        public MapInput(String map) {
            this(map, null);
        }
    }

    /** Records carried by the plan, one list per partition; records have no key. */
    public record SliceInput(List<List<byte[]>> slices) implements Input {
        public SliceInput {
            slices = slices.stream().map(List::copyOf).toList();
        }
    }

    /** Partition {@code p} of a shuffle written by an earlier stage. Records are (key, value). */
    public record ShuffleInput(int shuffle) implements Input {}

    /**
     * All of a shuffle of one partition written by an earlier stage, in every task: each member keeps one copy for its
     * tasks ({@link LookupRecords}). The job fails before the first of them when the shuffle is larger than
     * {@code maxBytes}. Records are (key, value).
     */
    public record BroadcastInput(int shuffle, long maxBytes) implements Input {
        public BroadcastInput {
            if (maxBytes < 1 || maxBytes > 1L << 30) {
                throw new IllegalArgumentException("A broadcast of 1 byte to 1 GiB: " + maxBytes);
            }
        }
    }

    /** What a stage produces. */
    public sealed interface Output permits ShuffleOutput, ResultOutput {}

    /** Records (key, value) spread over the partitions of a shuffle by their key. */
    public record ShuffleOutput(int shuffle, Partitioning partitioning) implements Output {}

    /** The job's result, one part per partition. */
    public record ResultOutput() implements Output {}

    /**
     * How shuffled records are spread. Only keyed shuffles group equal keys together.
     *
     * @param likeMaps   {@code true}: a record goes to the partition its key has in every map, so the
     *                   shuffle's partition {@code p} is co-located with the maps' partition {@code p};
     *                   {@code partitions} is then the cluster's partition count
     * @param partitions number of partitions
     * @param roundRobin spread unkeyed elements by input partition and local rank
     */
    public record Partitioning(boolean likeMaps, int partitions, boolean roundRobin) {
        public Partitioning(boolean likeMaps, int partitions) {
            this(likeMaps, partitions, false);
        }

        public static Partitioning roundRobin(int partitions) {
            return new Partitioning(false, partitions, true);
        }

        public String description() {
            return roundRobin ? "round robin" : likeMaps ? "like maps" : "hash";
        }

        public Partitioning {
            if (likeMaps && roundRobin) {
                throw new IllegalArgumentException("A round-robin shuffle cannot be co-partitioned with maps");
            }
            if (partitions < 1) {
                throw new IllegalArgumentException("A shuffle has at least one partition");
            }
        }

        /** The partition of {@code key} when not {@code likeMaps}: a hash of its bytes, stable across JVMs. */
        public int hashPartition(byte[] key) {
            int h = 1;
            for (byte b : key) {
                h = 31 * h + b;
            }
            h ^= h >>> 16;
            h *= 0x85ebca6b;
            h ^= h >>> 13;
            return Math.floorMod(h, partitions);
        }
    }

    // --- encoding -------------------------------------------------------------------------------
    // --- encoding -------------------------------------------------------------------------------

    // Retain byte identity for existing recovery keys. Only opted-in plans need the new header.
    private static final int VERSION = 2;
    private static final int VERSION_WITH_PURITY = 3;

    public byte[] encode() {
        return Codec.encode(this::write);
    }

    public static JobPlan decode(byte[] bytes) {
        return Codec.decode(bytes, JobPlan::read);
    }

    public void write(DataOutput out) throws IOException {
        out.writeByte(pureFunctions ? VERSION_WITH_PURITY : VERSION);
        if (pureFunctions) out.writeBoolean(true);
        out.writeInt(stages.size());
        for (Stage stage : stages) {
            writeStage(out, stage);
        }
        // Optional job-level trailer. Task specs still send just the executable stage.
        for (String line : explanations) {
            out.writeUTF(line);
        }
    }

    public static JobPlan read(DataInput in) throws IOException {
        int version = in.readByte();
        if (version != VERSION && version != VERSION_WITH_PURITY) {
            throw new IOException("Unknown job plan version " + version);
        }
        boolean pure = version == VERSION_WITH_PURITY && in.readBoolean();
        int count = BoundedInput.count(in, 1);
        List<Stage> stages = new ArrayList<>(count);
        for (int s = 0; s < count; s++) {
            stages.add(readStage(in));
        }
        List<String> lines = Fields.appended(
                in,
                body -> {
                    List<String> descriptions = new ArrayList<>(count);
                    for (int i = 0; i < count; i++) descriptions.add(body.readUTF());
                    return descriptions;
                },
                List.of());
        return new JobPlan(stages, lines, pure);
    }

    public static void writeStage(DataOutput out, Stage stage) throws IOException {
        out.writeInt(stage.id());
        out.writeInt(stage.partitions());
        out.writeInt(stage.inputs().size());
        for (Input input : stage.inputs()) {
            switch (input) {
                case MapInput(String map, List<byte[]> keys) -> {
                    out.writeByte(keys == null ? 0 : 4);
                    out.writeUTF(map);
                    if (keys != null) {
                        out.writeInt(keys.size());
                        for (byte[] key : keys) {
                            Fields.writeBytes(out, key);
                        }
                    }
                }
                case SliceInput(List<List<byte[]>> slices) -> {
                    out.writeByte(1);
                    out.writeInt(slices.size());
                    for (List<byte[]> slice : slices) {
                        out.writeInt(slice.size());
                        for (byte[] record : slice) {
                            Fields.writeBytes(out, record);
                        }
                    }
                }
                case ShuffleInput(int shuffle) -> {
                    out.writeByte(2);
                    out.writeInt(shuffle);
                }
                case BroadcastInput(int shuffle, long maxBytes) -> {
                    out.writeByte(3);
                    out.writeInt(shuffle);
                    out.writeLong(maxBytes);
                }
            }
        }
        switch (stage.output()) {
            case ShuffleOutput(int shuffle, Partitioning partitioning) -> {
                out.writeByte(partitioning.roundRobin() ? 2 : 0);
                out.writeInt(shuffle);
                if (!partitioning.roundRobin()) {
                    out.writeBoolean(partitioning.likeMaps());
                }
                out.writeInt(partitioning.partitions());
            }
            case ResultOutput result -> out.writeByte(1);
        }
        Fields.writeBytes(out, stage.pipeline());
        Fields.writeCapabilities(out, stage.requirements());
    }

    public static Stage readStage(DataInput in) throws IOException {
        int id = in.readInt();
        int partitions = in.readInt();
        int inputCount = BoundedInput.count(in, 1);
        List<Input> inputs = new ArrayList<>(inputCount);
        for (int i = 0; i < inputCount; i++) {
            inputs.add(
                    switch (in.readByte()) {
                        case 0 -> new MapInput(in.readUTF());
                        case 1 -> {
                            int n = BoundedInput.count(in, 1);
                            List<List<byte[]>> slices = new ArrayList<>(n);
                            for (int k = 0; k < n; k++) {
                                int size = BoundedInput.count(in, 1);
                                List<byte[]> slice = new ArrayList<>(size);
                                for (int r = 0; r < size; r++) {
                                    slice.add(Fields.readBytes(in));
                                }
                                slices.add(slice);
                            }
                            yield new SliceInput(slices);
                        }
                        case 2 -> new ShuffleInput(in.readInt());
                        case 3 -> new BroadcastInput(in.readInt(), in.readLong());
                        case 4 -> {
                            String map = in.readUTF();
                            int n = BoundedInput.count(in, 1);
                            List<byte[]> keys = new ArrayList<>(n);
                            for (int k = 0; k < n; k++) {
                                keys.add(Fields.readBytes(in));
                            }
                            yield new MapInput(map, keys);
                        }
                        default -> throw new IOException("Unknown stage input");
                    });
        }
        Output output = switch (in.readByte()) {
            case 0 -> new ShuffleOutput(in.readInt(), new Partitioning(in.readBoolean(), in.readInt()));
            case 1 -> new ResultOutput();
            case 2 -> new ShuffleOutput(in.readInt(), Partitioning.roundRobin(in.readInt()));
            default -> throw new IOException("Unknown stage output");
        };
        return new Stage(id, partitions, inputs, output, Fields.readBytes(in), Fields.readCapabilities(in));
    }
}
