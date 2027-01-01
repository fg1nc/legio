package io.fginc.legio.workflow;

import io.fginc.legio.workflow.WorkflowStatus.State;
import io.fginc.legio.workflow.WorkflowStatus.StepState;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.regex.Pattern;

/// What happened to a workflow, as [Workflows#history] read it: enough to draw its steps on a time line, to
/// explain its waits and to compare it with another one.
///
/// It is kept with the state of the workflow, in the same decisions: it survives the stop of every member, and
/// goes away with the workflow. It holds no data computed, no parameter of a task, and no message of an exception. The
/// file of [#source] shows the values given to its own parameters.
/// The times come from the clock of the member that conducts, and never go back.
///
/// @param id identifier of the workflow
/// @param code SHA-256 of its frozen code
/// @param source file it comes from, or null for a workflow written in Java or accepted by a version that did not keep
///     it
/// @param state of the whole
/// @param acceptedAt when it was accepted
/// @param submitter member that accepted it, and conducted it first
/// @param conductor member that conducts it, or that ended it
/// @param decidedAt last decision: the end of the workflow once its state is final, at most a few seconds ago
///     while a member conducts it. Null, as the submitter and the times of the steps, for a workflow that ended
///     with a version that kept no history
/// @param steps each one after those it depends on
/// @param events by time, without those that [#dropped] counts
/// @param dropped events left out: a workflow keeps its last 300, and the step that has the most loses its
///     oldest first
/// @param addresses host and port of the members named here, by identifier: one that left the cluster is known by
///     nothing else
public record WorkflowHistory(
        String id,
        String code,
        WorkflowSource source,
        State state,
        Instant acceptedAt,
        String submitter,
        String conductor,
        Instant decidedAt,
        List<Step> steps,
        List<Event> events,
        long dropped,
        Map<String, String> addresses) {
    /// Copies the lists.
    public WorkflowHistory {
        steps = List.copyOf(steps);
        events = List.copyOf(events);
        addresses = Map.copyOf(addresses);
    }

    /// {@return the step of this name}
    /// @throws IllegalArgumentException if the workflow has no such step
    public Step step(String name) {
        return steps.stream()
                .filter(step -> step.name().equals(name))
                .findFirst()
                .orElseThrow(() -> new IllegalArgumentException("Workflow '" + id + "' has no step '" + name + "'"));
    }

    /// A step.
    ///
    /// @param name its name in the workflow
    /// @param key what its result depends on, as [Workflow#steps] gives it. The steps of two workflows with the
    ///     same key compute the same thing
    /// @param kind what computes it
    /// @param dependsOn names it reads. Those that are no step are inputs
    /// @param state where it stands
    /// @param child as in [WorkflowStatus.Step#child]
    /// @param attempts as in [WorkflowStatus.Step#attempts]
    /// @param startedAt when it was allowed to start for the first time, or null
    /// @param endedAt when its final state was decided, or null
    /// @param usage what it consumed so far, or null when nothing is known
    public record Step(
            String name,
            String key,
            Workflow.Kind kind,
            List<String> dependsOn,
            StepState state,
            String child,
            long attempts,
            Instant startedAt,
            Instant endedAt,
            Usage usage) {
        /// Copies the names.
        public Step {
            dependsOn = List.copyOf(dependsOn);
        }
    }

    /// What a step consumed. A number is -1 when it is not measured for this kind of step.
    ///
    /// A batch step counts all its attempts. A Dataset or export step counts its last one.
    ///
    /// @param job identifier of its last Dataset job, that
    ///     [io.fginc.legio.dataset.api.Datasets#jobDiagnostics(String)] knows for some minutes, or null
    /// @param done indices computed, or entries written
    /// @param total indices to compute
    /// @param failed indices whose computation threw
    /// @param tasks tasks of its job
    /// @param retries tasks its job launched again
    /// @param stageMillis time its job spent in its stages, added up
    /// @param shuffledBytes bytes its job wrote between two stages
    /// @param receivedBytes bytes its tasks read from other members
    public record Usage(
            String job,
            long done,
            long total,
            long failed,
            long tasks,
            long retries,
            long stageMillis,
            long shuffledBytes,
            long receivedBytes) {
        static Usage ofBatch(long done, long total, long failed) {
            return new Usage(null, done, total, failed, -1, -1, -1, -1, -1);
        }

        static Usage started(String job) {
            return new Usage(job, -1, -1, -1, -1, -1, -1, -1, -1);
        }
    }

    /// Something that explains a delay.
    ///
    /// @param kind what it is
    /// @param step its step, or null when the whole workflow is concerned
    /// @param from when it began
    /// @param until when it ended, or null for a wait that lasts
    /// @param member the new conductor for a takeover, the member asked for a cancellation, or null
    /// @param cause why, or null for a cancellation
    /// @param attempt attempt that failed, the last one if there are several, or 0
    /// @param count attempts that failed one after the other for the same reason, or 0
    /// @param error class of the exception that made it fail, or null. Never its message
    public record Event(
            Kind kind,
            String step,
            Instant from,
            Instant until,
            String member,
            Cause cause,
            long attempt,
            int count,
            String error) {
        static final int MAX_CLASS = 200;
        private static final Pattern CLASS = Pattern.compile("[\\p{javaJavaIdentifierPart}./]{1," + MAX_CLASS + "}");

        /// {@return this name if it can be the one of a class, or null}
        static String classOnly(String name) {
            return name != null && CLASS.matcher(name).matches() ? name : null;
        }

        /// What an event is.
        public enum Kind {
            /// Another member conducts. Nobody did between [Event#from] and [Event#until].
            TAKEOVER,
            /// [Workflows#cancel] was called.
            CANCELLATION,
            /// A step in progress was held back, for one second at least.
            WAIT,
            /// Attempts of a step failed. The step itself failed if its state says so, and started again
            /// otherwise.
            FAILURE
        }
    }

    /// Why.
    public enum Cause {
        /// Takeover: the conductor left the cluster, alone or with every other member.
        LEFT,
        /// Takeover: the conductor entered maintenance.
        MAINTENANCE,
        /// Takeover: the conductor was still a member, but decided nothing more.
        SILENT,
        /// Takeover: the conductor stopped and came back before another member noticed.
        RESTARTED,
        /// Wait: the batch has no member that computes it yet.
        QUEUED,
        /// Wait: someone paused the batch, or this side of a network cut may not run it.
        PAUSED,
        /// Wait: the voters or the copies of the data do not answer.
        UNAVAILABLE,
        /// Wait or failure: the cluster, not the application, made an attempt fail.
        CLUSTER,
        /// Wait or failure: the destination of an export does not answer, or refused.
        DESTINATION,
        /// Failure: more indices failed than the step tolerates.
        INDICES,
        /// Failure: the application threw, or gave a result that cannot be kept.
        TASK,
        /// Failure: the batch was cancelled apart from its workflow.
        CANCELLED
    }
}
