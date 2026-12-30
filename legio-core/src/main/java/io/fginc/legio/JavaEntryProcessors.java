package io.fginc.legio;

import io.fginc.legio.api.Compute;
import io.fginc.legio.api.LegioException;
import io.fginc.legio.api.TextEntries;
import io.fginc.legio.internal.data.Maps;
import io.fginc.legio.spi.Serializer;

/**
 * Runs {@link EntryProcessor}s on this node, as their keys' primary: Java serialization for the
 * code, the node's {@link Serializer} for keys, values and results. A processor deployed with
 * {@link Applications#processor} runs with its application's classes.
 */
final class JavaEntryProcessors implements Maps.Processors {

    // The primary may be a storage-only member. Keep the serialized operation here.
    record TextEdit(Compute.Mutation operation, String value) implements EntryProcessor<String, String, String> {
        public String process(Entry<String, String> entry) {
            // Require text before modifying the entry. Prefix an existing value to retain absent results in batches.
            TextEntries.key(entry.key());
            String previous = entry.value();
            switch (operation) {
                case REMOVE -> entry.remove();
                case SET -> entry.setValue(value);
                case APPEND -> entry.setValue(previous == null ? value : previous + value);
            }
            return previous == null ? "" : "+" + previous;
        }
    }

    /** The same change, for a caller that only counts: no previous value leaves the primary. */
    record SilentTextEdit(Compute.Mutation operation, String value) implements EntryProcessor<String, String, String> {
        @Override
        public String process(Entry<String, String> entry) {
            new TextEdit(operation, value).process(entry);
            return null;
        }
    }

    private final java.util.function.Supplier<Applications> applications;
    private final Serializer serializer;
    private final io.fginc.legio.internal.serial.SerialFilter filter;

    JavaEntryProcessors(
            java.util.function.Supplier<Applications> applications,
            Serializer serializer,
            io.fginc.legio.internal.serial.SerialFilter filter) {
        this.applications = applications;
        this.serializer = serializer;
        this.filter = filter;
    }

    @Override
    public Maps.Processor prepare(byte[] bytes) throws Exception {
        Object decoded = TaskCodec.decode(bytes, filter);
        if (decoded instanceof Applications.DeployedProcessor<?, ?, ?> deployed) {
            Applications.Classes classes = applications.get().classes(deployed.application());
            EntryProcessor<Object, Object, Object> processor =
                    classes.run(() -> cast(TaskCodec.decode(deployed.bytes(), filter)));
            return (key, value) -> classes.run(() -> process(processor, key, value));
        }
        EntryProcessor<Object, Object, Object> processor = cast(decoded);
        return (key, value) -> process(processor, key, value);
    }

    private Maps.Processed process(EntryProcessor<Object, Object, Object> processor, byte[] key, byte[] value)
            throws Exception {
        ProcessorEntry<Object, Object> entry = new ProcessorEntry<>(
                StoredKeys.decode(serializer, key), value == null ? null : serializer.fromBytes(value));
        Object result = processor.process(entry);
        byte[] written = entry.changed() && entry.value() != null ? serializer.toBytes(entry.value()) : null;
        return new Maps.Processed(
                result == null ? null : serializer.toBytes(result), entry.changed(), written, entry.ttl());
    }

    @SuppressWarnings("unchecked")
    private static EntryProcessor<Object, Object, Object> cast(Object decoded) {
        if (!(decoded instanceof EntryProcessor<?, ?, ?> processor)) {
            throw new LegioException(
                    "Not an entry processor: " + decoded.getClass().getName());
        }
        return (EntryProcessor<Object, Object, Object>) processor;
    }

    @Override
    public byte[] encodeError(Throwable error) {
        try {
            return TaskCodec.encode(error);
        } catch (RuntimeException e) {
            return TaskCodec.encode(new LegioException("Entry processor failed: " + error));
        }
    }
}
