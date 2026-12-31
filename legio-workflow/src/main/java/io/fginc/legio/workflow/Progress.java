package io.fginc.legio.workflow;

import io.fginc.legio.Member;
import io.fginc.legio.engine.Codec;
import io.fginc.legio.spi.BoundedInput;
import io.fginc.legio.workflow.WorkflowStatus.State;
import io.fginc.legio.workflow.WorkflowStatus.StepState;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/// What the registry says of a workflow, besides its definition. Never changes: each decision gives another one.
///
/// @param cancelled whether the cancellation is recorded. It never goes back to false
/// @param steps in the order of [Definition#nodes], without the inputs
/// @param history when all this happened. Decides nothing
record Progress(boolean cancelled, List<Step> steps, History history) {
    /// Steps in progress at once. The others wait for a place, ready or not.
    static final int MAX_RUNNING = 32;

    /// The one before has no history.
    private static final int FORMAT = 2;
    /// Keeps the record of a large workflow small: the registry writes it again every few seconds.
    private static final int MAX_ERROR = 300;

    /// @param attempts attempts of its batch when the step ended, 0 before
    /// @param error why it failed, or what it waits for, or null
    record Step(StepState state, long attempts, String error) {
        static final Step PENDING = new Step(StepState.PENDING, 0, null);

        Step {
            if (error != null && error.length() > MAX_ERROR) error = error.substring(0, MAX_ERROR) + "…";
        }
    }

    Progress {
        steps = List.copyOf(steps);
    }

    /// {@return the first record of a workflow, with the steps that can start}
    ///
    /// @param submitter member that accepts it
    /// @param now time of the acceptance
    static Progress first(Definition definition, Member submitter, long now) {
        var steps = tasks(definition).stream().map(task -> Step.PENDING).toList();
        var history = History.first(steps.size(), submitter, now);
        var first = new Progress(false, steps, history).advanced(definition);
        return first.with(history.decided(first.steps(), List.of(), Map.of(), now));
    }

    static List<Definition.Task> tasks(Definition definition) {
        return definition.nodes().stream()
                .filter(Definition.Task.class::isInstance)
                .map(Definition.Task.class::cast)
                .toList();
    }

    /// The same, asked to stop.
    Progress asCancelled() {
        return new Progress(true, steps, history);
    }

    /// The same, with these facts.
    Progress with(History history) {
        return new Progress(cancelled, steps, history);
    }

    /// The same, with the end of some steps.
    ///
    /// @param ends by position. A step already over keeps its state
    Progress with(Map<Integer, Step> ends) {
        if (ends.isEmpty()) return this;
        var next = new ArrayList<>(steps);
        ends.forEach((i, end) -> {
            if (!next.get(i).state().terminal()) next.set(i, end);
        });
        return new Progress(cancelled, next, history);
    }

    /// Decides what the steps not started become: they start once all they read succeeded, are blocked as
    /// soon as one failed, and are cancelled with the workflow.
    Progress advanced(Definition definition) {
        var states = new HashMap<String, StepState>();
        var next = new ArrayList<Step>();
        long running =
                steps.stream().filter(step -> step.state() == StepState.RUNNING).count();
        for (var node : definition.nodes()) {
            if (!(node instanceof Definition.Task task)) {
                states.put(node.name(), StepState.SUCCEEDED);
                continue;
            }
            var step = steps.get(next.size());
            if (step.state() == StepState.PENDING) {
                var state = ready(task, states);
                if (state == StepState.RUNNING && ++running > MAX_RUNNING) state = StepState.PENDING;
                if (state != StepState.PENDING) step = new Step(state, 0, null);
            }
            states.put(task.name(), step.state());
            next.add(step);
        }
        return new Progress(cancelled, next, history);
    }

    private StepState ready(Definition.Task task, Map<String, StepState> states) {
        if (cancelled) return StepState.CANCELLED;
        boolean ready = true;
        for (String upstream : task.dependsOn()) {
            var state = states.get(upstream);
            if (state == StepState.FAILED || state == StepState.BLOCKED) return StepState.BLOCKED;
            ready &= state == StepState.SUCCEEDED;
        }
        return ready ? StepState.RUNNING : StepState.PENDING;
    }

    /// Whether every step reached its final state.
    boolean over() {
        return steps.stream().allMatch(step -> step.state().terminal());
    }

    /// @param active whether the registry still expects decisions
    State state(boolean active) {
        if (active) return cancelled ? State.CANCELLING : State.RUNNING;
        if (cancelled) return State.CANCELLED;
        return steps.stream().allMatch(step -> step.state() == StepState.SUCCEEDED) ? State.SUCCEEDED : State.FAILED;
    }

    byte[] encode() {
        return Codec.encode(out -> {
            out.writeInt(FORMAT);
            out.writeBoolean(cancelled);
            out.writeInt(steps.size());
            for (var step : steps) {
                out.writeUTF(step.state().name());
                out.writeLong(step.attempts());
                Codec.writeString(out, step.error());
            }
            history.write(out);
        });
    }

    static Progress decode(byte[] bytes) {
        return Codec.decodeExact(bytes, in -> {
            int format = in.readInt();
            if (format != FORMAT && format != FORMAT - 1)
                throw new java.io.IOException("Unsupported workflow progress format " + format);
            boolean cancelled = in.readBoolean();
            var steps = new ArrayList<Step>();
            for (int i = BoundedInput.count(in, 2); i > 0; i--) {
                steps.add(new Step(StepState.valueOf(in.readUTF()), in.readLong(), Codec.readString(in)));
            }
            var history = format == FORMAT ? History.read(in, steps.size()) : History.unknown(steps.size());
            return new Progress(cancelled, steps, history);
        });
    }
}
