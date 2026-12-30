package io.fginc.legio.dataset.api;

import io.fginc.legio.Applications;
import io.fginc.legio.LegioNode;
import io.fginc.legio.MemberContext;
import io.fginc.legio.api.LegioException;
import io.fginc.legio.dataset.client.protocol.StageCode;
import io.fginc.legio.spi.BoundedInput;
import io.fginc.legio.spi.Serializer;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.Serializable;
import java.io.UncheckedIOException;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Runs the stages of datasets on this node: pipelines with Java serialization, elements with the
 * node's {@link Serializer}.
 *
 * <p>Decoding a pipeline resolves what its functions captured: a {@link Broadcast} gets its value
 * from this member's {@link BroadcastStore}, an {@link Accumulator} becomes a copy for this run. The
 * copies that were added to come back as the run's side data (see {@link #updates}). A stage that
 * stores a cached dataset gets this member's {@link DatasetCache} to write to. A pipeline planned by the
 * code of a deployed application is decoded and run with that application's classes, and one planned
 * with a {@link StageCode} with the classes and the formats this code opens.
 */
final class JavaDatasetRuntime implements DatasetRuntime {

    private final StagePipeline.Context context;
    private final BroadcastStore broadcasts;
    private final MemberContext filter;

    JavaDatasetRuntime(LegioNode legio, Serializer serializer, BroadcastStore broadcasts) {
        this.context = new StagePipeline.Context(serializer, legio);
        this.broadcasts = broadcasts;
        this.filter = MemberContext.of(legio);
    }

    @Override
    public byte[] task(byte[] description) {
        return MemberContext.encodeTask(new Task(description));
    }

    /** A stage's pipeline, with the application whose code is planning it, if any. */
    static byte[] encode(StagePipeline pipeline) {
        byte[] bytes = MemberContext.encodeTask(pipeline);
        if (Applications.current() instanceof StageCode.Planner planner) {
            return MemberContext.encodeTask(new CodedPipeline(planner.code(), bytes));
        }
        String application = Applications.current().application();
        return application == null ? bytes : MemberContext.encodeTask(new DeployedPipeline(application, bytes));
    }

    @Override
    public byte[] run(byte[] pipeline, List<Iterator<Record>> inputs, RecordSink output) throws Exception {
        Map<String, Accumulator<?>> accumulators = new LinkedHashMap<>();
        Object decoded = decode(pipeline, accumulators);
        if (decoded instanceof DeployedPipeline(String application, byte[] bytes)) {
            return context.legio()
                    .applications()
                    .classes(application)
                    .run(() -> run((StagePipeline) decode(bytes, accumulators), accumulators, inputs, output, context));
        }
        if (decoded instanceof CodedPipeline(StageCode code, byte[] bytes)) {
            var opened = code.open(context.legio());
            var frozen = new StagePipeline.Context(opened.format(), context.legio());
            return opened.classes()
                    .run(() -> run((StagePipeline) decode(bytes, accumulators), accumulators, inputs, output, frozen));
        }
        return run((StagePipeline) decoded, accumulators, inputs, output, context);
    }

    private byte[] run(
            StagePipeline stage,
            Map<String, Accumulator<?>> accumulators,
            List<Iterator<Record>> inputs,
            RecordSink output,
            StagePipeline.Context context)
            throws Exception {
        stage.run(inputs, output, context);
        return encode(accumulators);
    }

    /** Decodes a pipeline, bound to this member; {@code accumulators} gets the copies made for this run. */
    private Object decode(byte[] pipeline, Map<String, Accumulator<?>> accumulators) throws Exception {
        return filter.decodeTask(pipeline, captured -> switch (captured) {
            case Broadcast<?> b -> bind(b);
            case Accumulator<?> a -> accumulators.computeIfAbsent(a.id(), id -> a.forTask());
            case DatasetCache.Writer w -> w.boundTo(Datasets.on(context.legio()).caches());
            default -> captured;
        });
    }

    @SuppressWarnings("unchecked")
    private Broadcast<Object> bind(Broadcast<?> broadcast) {
        return ((Broadcast<Object>) broadcast).boundTo(broadcasts.value(broadcast.id()));
    }

    /** The values of the copies that were added to, by accumulator id; {@code null} for none. */
    private static byte[] encode(Map<String, Accumulator<?>> accumulators) {
        Map<String, Object> touched = new LinkedHashMap<>();
        accumulators.forEach((id, a) -> {
            if (a.touched()) {
                touched.put(id, a.value());
            }
        });
        if (touched.isEmpty()) {
            return null;
        }
        ByteArrayOutputStream buffer = new ByteArrayOutputStream();
        try (DataOutputStream out = new DataOutputStream(buffer)) {
            out.writeInt(touched.size());
            for (Map.Entry<String, Object> e : touched.entrySet()) {
                if (!(e.getValue() instanceof Serializable value)) {
                    throw new LegioException("The value of accumulator " + e.getKey() + " is not Serializable: "
                            + e.getValue().getClass().getName());
                }
                byte[] bytes = MemberContext.encodeTask(value);
                out.writeUTF(e.getKey());
                out.writeInt(bytes.length);
                out.write(bytes);
            }
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        return buffer.toByteArray();
    }

    /**
     * What a run's side data adds to each accumulator, by accumulator id.
     *
     * @throws LegioException when a value cannot be read here
     */
    static Map<String, Object> updates(byte[] sideData, MemberContext filter) {
        Map<String, Object> updates = new LinkedHashMap<>();
        try (DataInputStream in = new BoundedInput(sideData)) {
            int count = in.readInt();
            for (int i = 0; i < count; i++) {
                String id = in.readUTF();
                byte[] bytes = new byte[BoundedInput.count(in, 1)];
                in.readFully(bytes);
                updates.put(id, filter.decodeTask(bytes));
            }
        } catch (IOException | ClassNotFoundException e) {
            throw new LegioException("Cannot read accumulator updates: " + e, e);
        }
        return updates;
    }

    /**
     * A compute task carrying a dataset task's description: the task runtime hands it to the
     * node's dataset engine and returns the engine's answer as it is.
     */
    record Task(byte[] description) implements MemberContext.BinaryTask {
        public byte[] call(LegioNode member) throws Exception {
            return MemberContext.of(member).engine(DatasetEngine.class).execute(description);
        }
    }

    /** A {@link StagePipeline} to resolve in an application's classes. */
    private record DeployedPipeline(String application, byte[] bytes) implements Serializable {}

    /** A {@link StagePipeline} to resolve in the classes that {@code code} opens. */
    private record CodedPipeline(StageCode code, byte[] bytes) implements Serializable {}
}
