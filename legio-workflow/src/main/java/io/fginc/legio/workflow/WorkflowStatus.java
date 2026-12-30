package io.fginc.legio.workflow;

import java.time.Instant;
import java.util.List;

/// Where a workflow stands, as [Workflows#status] read it.
///
/// @param id identifier of the workflow
/// @param definition SHA-256 of its definition, as in the receipt
/// @param acceptedAt when it was accepted
/// @param state of the whole
/// @param steps each one after those it depends on. The inputs are not steps
public record WorkflowStatus(String id, String definition, Instant acceptedAt, State state, List<Step> steps) {
    /// Copies the steps.
    public WorkflowStatus {
        steps = List.copyOf(steps);
    }

    /// {@return the step of this name}
    /// @throws IllegalArgumentException if the workflow has no such step
    public Step step(String name) {
        return steps.stream()
                .filter(step -> step.name().equals(name))
                .findFirst()
                .orElseThrow(() -> new IllegalArgumentException("Workflow '" + id + "' has no step '" + name + "'"));
    }

    /// State of a workflow.
    public enum State {
        /// Some steps can still give something, even if another one already failed.
        RUNNING,
        /// The cancellation is recorded, and the steps in progress are being stopped.
        CANCELLING,
        /// Every step succeeded.
        SUCCEEDED,
        /// At least one step failed, and nothing else can run.
        FAILED,
        /// Stopped by [Workflows#cancel]. The steps that had succeeded keep their output.
        CANCELLED;

        /// Whether the state is final.
        public boolean terminal() {
            return this == SUCCEEDED || this == FAILED || this == CANCELLED;
        }
    }

    /// State of a step.
    public enum StepState {
        /// Waits for the steps it reads, or for one of the places of the steps in progress.
        PENDING,
        /// Being computed, or about to be.
        RUNNING,
        /// Its output is complete and will not change, or its export is in the destination.
        SUCCEEDED,
        /// It has no output. For an export, the destination may still hold it: see [Step#child].
        FAILED,
        /// It will never run: a step it reads, directly or not, failed.
        BLOCKED,
        /// The workflow was cancelled before the step ended.
        CANCELLED;

        /// Whether the state is final.
        public boolean terminal() {
            return this != PENDING && this != RUNNING;
        }
    }

    /// A step.
    ///
    /// @param name its name in the workflow
    /// @param state where it stands
    /// @param child identifier of the durable batch that computes it, or, for an export, the one it has in its
    ///     destination, given to [io.fginc.legio.dataset.api.DataSink] as `writeId`. Null for a Dataset step and
    ///     for a step that never started
    /// @param attempts times a member started it. A takeover after the loss of a member counts one more, unless
    ///     nothing was left to compute
    /// @param error why it failed or is blocked, or what it waits for while it runs, or null
    /// @param output map holding the entries of a Dataset step, or one [io.fginc.legio.batch.Batch.Result] per
    ///     index of a batch step. Null for an export and until the step succeeds. Never write to it, and
    ///     read it with [io.fginc.legio.LegioNode#memberMap]
    public record Step(String name, StepState state, String child, long attempts, String error, String output) {}
}
