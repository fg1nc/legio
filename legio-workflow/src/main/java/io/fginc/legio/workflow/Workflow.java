package io.fginc.legio.workflow;

import io.fginc.legio.batch.Batch;
import io.fginc.legio.batch.FrozenCode;
import io.fginc.legio.batch.Snapshot;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/// Batch, Dataset and export steps linked by what they read, checked before anything runs.
///
/// ```java
/// var workflow = Workflow.named("close-2026-12-24", code);
/// var positions = workflow.input("positions", frozen, String.class, Position.class);
/// var losses = workflow.batch("losses", 0, 100_000, new Scenario(42, positions), credits);
/// var exposure = workflow.dataset("exposure", new Exposure(positions));
/// var report = workflow.dataset("report", new Report(losses, exposure));
/// workflow.export("publish", new ReportRows(report), "reporting", "daily_risk");
/// var close = workflow.build();
/// ```
///
/// `losses` and `exposure` do not depend on each other. `report` depends on both, because its record has
/// their outputs as components. Nothing else declares the dependencies.
///
/// Names have 1 to 64 letters, digits, `_` or `-`, and the identifier of the workflow up to 100.
/// The parameters of a task are copied when its step is declared.
public final class Workflow {
    private final Definition definition;
    private final WorkflowSource source;
    private final List<Step> steps;

    Workflow(Definition definition) {
        this(definition, null);
    }

    private Workflow(Definition definition, WorkflowSource source) {
        this.definition = definition;
        this.source = source;
        var keys = definition.keys();
        steps = definition.nodes().stream()
                .map(node -> new Step(node.name(), node.kind(), node.dependsOn(), keys.get(node.name())))
                .toList();
    }

    /// Starts a workflow.
    ///
    /// @param id identifier chosen by the application, a new one for each run on other data
    /// @param code JARs holding the tasks and their dependencies
    /// @throws IllegalArgumentException if the identifier or the code digest is invalid
    public static Builder named(String id, FrozenCode code) {
        return new Builder(id, code);
    }

    /// The identifier given to [#named].
    public String id() {
        return definition.id();
    }

    /// Inputs and steps, each one after those it depends on.
    public List<Step> steps() {
        return steps;
    }

    /// {@return the file it comes from, or null if the application wrote it in Java}
    public WorkflowSource source() {
        return source;
    }

    Definition definition() {
        return definition;
    }

    /// What an input or a step is.
    public enum Kind {
        /// An immutable copy of a map.
        INPUT,
        /// One result per index.
        BATCH,
        /// The entries of a dataset.
        DATASET,
        /// Rows written outside the cluster. It produces no [Output].
        EXPORT
    }

    /// One input or one step.
    ///
    /// @param name name given to the builder
    /// @param kind what it is
    /// @param dependsOn names of the inputs and steps it reads, in alphabetical order
    /// @param key SHA-256, in hexadecimal, of everything its result depends on: the code, the parameters,
    ///     the range and the credits, the destination, the content of the inputs, and the keys of what it
    ///     reads. Changing one
    ///     of them changes this key and those of the steps downstream, and no other. The identifier of the
    ///     workflow and the name of the step itself do not count
    public record Step(String name, Kind kind, List<String> dependsOn, String key) {
        /// Copies the dependencies.
        public Step {
            dependsOn = List.copyOf(dependsOn);
        }
    }

    /// Declares the steps, each one after those it reads. Every method refuses an invalid step at once, with
    /// an [IllegalArgumentException] naming the step and what to change. For one thread at a time.
    public static final class Builder {
        private final String id;
        private final String code;
        private final Map<String, Definition.Node> nodes = new HashMap<>();
        private final Map<String, Types.Entry> outputs = new HashMap<>();
        private WorkflowSource source;

        private Builder(String id, FrozenCode code) {
            this.id = Definition.checkedId(id);
            this.code = Definition.checkedDigest("The frozen code", code.digest());
        }

        /// Declares data the steps read.
        ///
        /// @param name name of this input in the workflow
        /// @param snapshot copy made by [io.fginc.legio.batch.DurableBatches#freeze]
        /// @param key class of the keys. A generic class such as `List` stays raw in the tasks too
        /// @param value class of the values
        /// @throws IllegalArgumentException if the name is invalid or taken, or if a class is primitive
        public <K, V> Output<K, V> input(String name, Snapshot snapshot, Class<K> key, Class<V> value) {
            Objects.requireNonNull(snapshot, "snapshot");
            add(new Definition.Input(name, snapshot, type(name, key), type(name, value)));
            return output(name, new Types.Entry(type(name, key), type(name, value)));
        }

        private static String type(String input, Class<?> type) {
            if (type.isPrimitive()) {
                throw Definition.refused(input, "has type " + type + ": give the class of the objects, such as Long");
            }
            return Types.name(type);
        }

        /// Declares a computation over a range of indices, all of which must succeed.
        ///
        /// @param step name of the step
        /// @param fromInclusive first index
        /// @param toExclusive upper bound, excluded
        /// @param task a named record
        /// @param credits outstanding packet and byte limits
        /// @return the results by index
        /// @throws IllegalArgumentException if the step is invalid
        public <T> Output<Long, T> batch(
                String step, long fromInclusive, long toExclusive, BatchTask<T> task, Batch.Credits credits) {
            return batch(step, fromInclusive, toExclusive, task, credits, 0);
        }

        /// The same, accepting that some indices fail. Those have no entry in the output, so the steps that
        /// read it must expect gaps.
        ///
        /// @param step name of the step
        /// @param fromInclusive first index
        /// @param toExclusive upper bound, excluded
        /// @param task a named record
        /// @param credits outstanding packet and byte limits
        /// @param toleratedFailures failed indices above which the step fails, fewer than the range has
        /// @return the results by index
        /// @throws IllegalArgumentException if the step is invalid
        public <T> Output<Long, T> batch(
                String step,
                long fromInclusive,
                long toExclusive,
                BatchTask<T> task,
                Batch.Credits credits,
                long toleratedFailures) {
            Objects.requireNonNull(credits, "credits");
            var checked = Tasks.encode(this, step, Kind.BATCH, task, outputs);
            add(new Definition.BatchStep(
                    step, checked.task(), checked.dependsOn(), fromInclusive, toExclusive, toleratedFailures, credits));
            return output(step, checked.output());
        }

        /// Declares a computation on datasets.
        ///
        /// @param step name of the step
        /// @param task a named record
        /// @return the entries of the dataset
        /// @throws IllegalArgumentException if the step is invalid
        public <K, V> Output<K, V> dataset(String step, DatasetTask<K, V> task) {
            var checked = Tasks.encode(this, step, Kind.DATASET, task, outputs);
            add(new Definition.DatasetStep(step, checked.task(), checked.dependsOn()));
            return output(step, checked.output());
        }

        /// Declares rows to write outside the cluster, once all that the task reads is computed.
        ///
        /// All the rows come from one computation and go in one partition, so the sinks of Legio show all of
        /// them or none, even if the step starts again: one file, or one transaction. A single member writes
        /// them. Split a large export in several steps.
        ///
        /// No step can read an export. If one of them must follow another, put them in two workflows.
        ///
        /// @param step name of the step
        /// @param task a named record
        /// @param destination [name][ExportDestination#name()] of a destination that every member that computes
        ///     has
        /// @param target what to write there, such as a table or a directory. The workflow keeps it on disk and
        ///     shows it: never put a password in it
        /// @throws IllegalArgumentException if the step is invalid
        public void export(String step, ExportTask task, String destination, String target) {
            Objects.requireNonNull(destination, "destination");
            Objects.requireNonNull(target, "target");
            var checked = Tasks.encode(this, step, Kind.EXPORT, task, outputs);
            add(new Definition.ExportStep(step, checked.task(), checked.dependsOn(), destination, target));
        }

        /// Keeps the file this workflow comes from, for the operator pages. It changes neither the steps nor their
        /// keys.
        ///
        /// @param source what the pages show, or null for nothing. Never put a password in it
        /// @throws IllegalArgumentException if it is too large
        public Builder source(WorkflowSource source) {
            if (source != null) source.encode();
            this.source = source;
            return this;
        }

        private void add(Definition.Node node) {
            if (nodes.putIfAbsent(node.name(), node) != null) throw Definition.duplicate(node.name());
        }

        private <K, V> Output<K, V> output(String name, Types.Entry type) {
            outputs.put(name, type);
            return new Output<>(name, this);
        }

        /// Checks the whole. The builder can go on afterwards, without effect on the workflow returned.
        ///
        /// @throws IllegalArgumentException if there is no step, or if the definition is too large
        public Workflow build() {
            var definition = new Definition(id, code, new ArrayList<>(nodes.values()));
            definition.encode();
            return new Workflow(definition, source);
        }
    }
}
