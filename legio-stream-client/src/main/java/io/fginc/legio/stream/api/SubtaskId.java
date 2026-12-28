package io.fginc.legio.stream.api;

/**
 * One subtask of a running stream: instance {@code index} of operator {@code operator} (operators
 * numbered from the sources on) of stream job {@code job}, as deployed in generation
 * {@code generation} of the job.
 *
 * <p>Each deployment of a job (start, restart, takeover by another member) has a new, higher
 * generation; a subtask of an earlier one may still run on a member that missed its stop, and the
 * generation tells it apart from the current one. Two ids of the same subtask in different
 * generations are not equal; {@link #same} compares them without the generation.
 *
 * @param generation the deployment of the job this subtask belongs to; 0 when it does not matter
 */
public record SubtaskId(String job, int operator, int index, long generation) {

    /** Subtask {@code index} of operator {@code operator} of {@code job}, generation 0. */
    public SubtaskId(String job, int operator, int index) {
        this(job, operator, index, 0);
    }

    // --- generations ---

    /** The same subtask in generation {@code generation}. */
    public SubtaskId inGeneration(long generation) {
        return new SubtaskId(job, operator, index, generation);
    }

    /** Whether {@code other} is the same subtask as this one, whatever their generations. */
    public boolean same(SubtaskId other) {
        return job.equals(other.job) && operator == other.operator && index == other.index;
    }
}
