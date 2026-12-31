package io.fginc.legio.workflow;

import io.fginc.legio.MemberContext;
import io.fginc.legio.StoredKeys;
import io.fginc.legio.TaskContext;
import io.fginc.legio.api.Consistency;
import io.fginc.legio.api.LegioException;
import io.fginc.legio.batch.protocol.ParentBatches;
import io.fginc.legio.dataset.api.DataSink;
import io.fginc.legio.dataset.api.Dataset;
import io.fginc.legio.workflow.internal.WorkflowProvider;
import java.util.HashMap;
import java.util.Iterator;
import java.util.Map;

/// How the tasks of a Dataset step read published copies and write their own entries: as the bytes the maps
/// store, with the frozen formats.
final class StepRows {
    private StepRows() {}

    record Key<K>() implements Dataset.Function<Map.Entry<byte[], byte[]>, K> {
        @Override
        @SuppressWarnings("unchecked")
        public K apply(Map.Entry<byte[], byte[]> row) {
            return (K) StepClasses.current().format().fromBytes(row.getKey());
        }
    }

    record Value<V>() implements Dataset.Function<Map.Entry<byte[], byte[]>, V> {
        @Override
        @SuppressWarnings("unchecked")
        public V apply(Map.Entry<byte[], byte[]> row) {
            return (V) StepClasses.current().format().fromBytes(row.getValue());
        }
    }

    /// Writes the entries of one attempt. A partition ends once two copies hold them all, however long a
    /// machine stays away.
    ///
    /// @param map map of this attempt
    /// @param workflow workflow it computes for, with the prefix of its frozen objects and its registration
    record Sink<K, V>(String map, String workflow, String objects, String registration)
            implements DataSink<Map.Entry<K, V>> {
        private static final int PAGE = 1024 * 1024;

        @Override
        public void write(String writeId, int partition, Iterator<? extends Map.Entry<K, V>> entries, TaskContext task)
                throws Exception {
            var format = StepClasses.current().format();
            var page = new HashMap<byte[], byte[]>();
            long size = 0;
            while (entries.hasNext()) {
                var entry = entries.next();
                if (entry.getKey() == null || entry.getValue() == null) {
                    throw new IllegalArgumentException(
                            "The dataset gives a null key or value: leave these entries out, or give them a value");
                }
                byte[] key = StoredKeys.encode(format, entry.getKey());
                byte[] value = format.toBytes(entry.getValue());
                page.put(key, value);
                size += key.length + value.length;
                if (size < PAGE) continue;
                write(task, page);
                page.clear();
                size = 0;
            }
            if (!page.isEmpty()) write(task, page);
        }

        private void write(TaskContext task, Map<byte[], byte[]> page) throws Exception {
            var member = MemberContext.of(task.legio());
            var rows = member.storedMap(map).withConsistency(Consistency.QUORUM);
            try {
                rows.putAll(page);
            } catch (LegioException missing) {
                // Only the answer for a single key says whether waiting can help.
                for (var entry : page.entrySet()) {
                    ParentBatches.confirmed(() -> {
                        rows.set(entry.getKey(), entry.getValue());
                        return null;
                    });
                }
            }
            // Its conductor may be gone, and the workflow forgotten since: these rows would stay for ever.
            var conductors = (Conductors) member.engine(WorkflowProvider.class).conducting();
            var parent = conductors.batches(workflow, objects).under(registration);
            if (ParentBatches.confirmed(parent::lasts)) return;
            ParentBatches.confirmed(() -> {
                rows.clear();
                return null;
            });
            throw new IllegalStateException("Workflow " + workflow + " was forgotten");
        }
    }
}
