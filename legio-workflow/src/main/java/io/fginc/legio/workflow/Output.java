package io.fginc.legio.workflow;

import java.io.Serializable;

/// What an input or a step of a [Workflow] gives, seen as keys and values. The builder returns it. A
/// task that reads it takes it as a record component declared `Output<K, V>`, which is what makes one
/// step depend on another.
///
/// A handle only serves in the workflow that made it, and holds no data.
///
/// @param <K> type of the keys
/// @param <V> type of the values
public final class Output<K, V> implements Serializable {
    private static final long serialVersionUID = 1;

    private final String name;
    /// The builder that made this handle. Null once decoded, where the name alone designates the producer.
    private final transient Workflow.Builder owner;

    Output(String name, Workflow.Builder owner) {
        this.name = name;
        this.owner = owner;
    }

    /// Name of the input or of the step.
    public String name() {
        return name;
    }

    Workflow.Builder owner() {
        return owner;
    }

    @Override
    public String toString() {
        return "Output[" + name + "]";
    }
}
