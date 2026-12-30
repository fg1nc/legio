package io.fginc.legio.workflow;

import io.fginc.legio.MemberContext;
import io.fginc.legio.TaskContext;
import io.fginc.legio.batch.Snapshot;
import io.fginc.legio.batch.protocol.ParentBatches;
import io.fginc.legio.dataset.api.DataSink;
import io.fginc.legio.dataset.api.Row;
import io.fginc.legio.spi.ServiceDirectory.Capability;
import io.fginc.legio.workflow.internal.WorkflowProvider;
import java.io.Serializable;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.Set;

/// Opens the destination on the member that uses it. What travels with the job, and stays in the cluster while
/// it runs, is only the name of the destination.
///
/// @param inputs copies the rows come from
/// @param requirements what a member needs to write there
/// @param localRequirements what the conductor needs to begin and end the export
record ExportSink(
        String destination,
        String target,
        String workflow,
        String objects,
        List<Copy> inputs,
        Set<Capability> requirements,
        Set<Capability> localRequirements)
        implements DataSink<Row> {

    /// A [Snapshot] that travels.
    private record Copy(String name, String map, long entries, String digest) implements Serializable {
        static Copy of(Snapshot snapshot) {
            return new Copy(snapshot.name(), snapshot.map(), snapshot.entries(), snapshot.digest());
        }

        Snapshot snapshot() {
            return new Snapshot(name, map, entries, digest);
        }
    }

    /// @throws DestinationException if this member cannot open it, or if it cannot be written again
    static ExportSink of(Definition.ExportStep step, String workflow, String objects, List<Snapshot> inputs)
            throws DestinationException {
        var destination = Destinations.required(step.destination());
        return using(destination, step.target(), sink -> {
            if (!sink.repeatable()) {
                throw DestinationException.refused(
                        destination.name(),
                        "gives a " + sink.getClass().getName()
                                + ", which is not repeatable: an export that starts again could be written twice");
            }
            return new ExportSink(
                    destination.name(),
                    step.target(),
                    workflow,
                    objects,
                    inputs.stream().map(Copy::of).toList(),
                    with(destination, sink.requirements()),
                    with(destination, sink.localRequirements()));
        });
    }

    private static Set<Capability> with(ExportDestination destination, Set<Capability> others) {
        var all = new HashSet<>(others);
        all.add(destination.capability());
        return Set.copyOf(all);
    }

    @Override
    public boolean repeatable() {
        return true; // checked by [#of]
    }

    @Override
    public void prepare(String writeId, int partitions) throws DestinationException {
        using(sink -> {
            sink.prepare(writeId, partitions);
            return null;
        });
    }

    @Override
    public void commit(String writeId, int partitions) throws DestinationException {
        using(sink -> {
            sink.commit(writeId, partitions);
            return null;
        });
    }

    @Override
    public void write(String writeId, int partition, Iterator<? extends Row> rows, TaskContext task)
            throws DestinationException {
        var provider = MemberContext.of(task.legio()).engine(WorkflowProvider.class);
        var batches = ((Conductors) provider.conducting()).batches(workflow, objects);
        var read = new Rows(rows, Thread.currentThread().getContextClassLoader(), () -> requireWhole(batches));
        try {
            using(sink -> {
                sink.write(writeId, partition, read, task);
                return null;
            });
        } catch (DestinationException consequence) {
            if (read.failure == null) throw consequence;
        }
        read.rethrow();
    }

    /// A copy that lost entries gave wrong rows.
    private void requireWhole(ParentBatches batches) {
        for (var input : inputs) batches.rows(input.snapshot());
    }

    // --- the code of the application

    @FunctionalInterface
    private interface Use<T> {
        T with(DataSink<? super Row> sink) throws Exception;
    }

    private <T> T using(Use<T> use) throws DestinationException {
        return using(Destinations.required(destination), target, use);
    }

    /// Runs with the classes of the member, since the frozen code does not contain the destination.
    private static <T> T using(ExportDestination destination, String target, Use<T> use) throws DestinationException {
        var thread = Thread.currentThread();
        var previous = thread.getContextClassLoader();
        thread.setContextClassLoader(destination.getClass().getClassLoader());
        try {
            var sink = destination.open(target);
            if (sink == null) throw DestinationException.refused(destination.name(), "opens nothing");
            return use.with(sink);
        } catch (DestinationException known) {
            throw known;
        } catch (Throwable failure) {
            if (failure instanceof InterruptedException) thread.interrupt();
            throw DestinationException.of(destination, failure);
        } finally {
            thread.setContextClassLoader(previous);
        }
    }

    /// The rows as the destination reads them. They are computed on the way, with the frozen classes. The end is
    /// given only once everything read is known to be right, so that the destination never keeps a wrong export.
    private static final class Rows implements Iterator<Row> {
        private final Iterator<? extends Row> rows;
        private final ClassLoader frozen;
        private final Runnable check;
        /// What the computation threw, whatever the destination makes of it.
        private Throwable failure;

        private boolean checked;

        Rows(Iterator<? extends Row> rows, ClassLoader frozen, Runnable check) {
            this.rows = rows;
            this.frozen = frozen;
            this.check = check;
        }

        @Override
        public boolean hasNext() {
            return computed(() -> {
                if (rows.hasNext()) return true;
                if (!checked) check.run();
                checked = true;
                return false;
            });
        }

        @Override
        public Row next() {
            if (!hasNext()) throw new NoSuchElementException();
            return computed(() -> {
                Row row = rows.next();
                if (row == null) throw new IllegalArgumentException("The dataset gives a null row: leave it out");
                return row;
            });
        }

        private <T> T computed(java.util.function.Supplier<T> action) {
            // A destination that goes on after a failure would keep a part of the rows.
            if (failure != null) throw new IllegalStateException("A row could not be computed", failure);
            var thread = Thread.currentThread();
            var destination = thread.getContextClassLoader();
            thread.setContextClassLoader(frozen);
            try {
                return action.get();
            } catch (RuntimeException | Error thrown) {
                failure = thrown;
                // A sink can forget to undo its work for an Error, and some drivers then commit it.
                throw new IllegalStateException("A row could not be computed", thrown);
            } finally {
                thread.setContextClassLoader(destination);
            }
        }

        void rethrow() {
            if (failure instanceof RuntimeException thrown) throw thrown;
            if (failure instanceof Error thrown) throw thrown;
        }
    }
}
