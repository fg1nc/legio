package io.fginc.legio.dataset;

import io.fginc.legio.Member;
import io.fginc.legio.dataset.api.JobPlan;
import java.util.List;
import java.util.Map;
import java.util.function.IntFunction;

/**
 * Chooses which member computes each missing partition of a stage. The coordinator asks again at
 * every round, with the cluster as it is then: a partition left out of every assignment (no
 * member fits yet) is asked for again at the next round.
 *
 * <p>A stage that {@linkplain JobPlan.Stage#readsMaps() reads maps} prefers its partition primary when that member
 * advertises Dataset. Other workers can read its entries through the paged map interface.
 */
public interface TaskPlacement {

    /**
     * The tasks to send for {@code partitions} of {@code stage}: each assignment is one compute task,
     * so a member can get several to run them in parallel.
     */
    List<Assignment> assign(JobPlan.Stage stage, List<Integer> partitions, View view);

    /** A compute task: these partitions of the stage, on this member. */
    record Assignment(Member member, int[] partitions) {}

    /**
     * The cluster and the job, as the coordinator sees them now.
     *
     * @param dataMembers members that run tasks, in a stable order
     * @param primary     the primary of a cluster partition, {@code null} when it has none yet
     * @param done        per stage, the partitions computed and where (for map outputs: the member that
     *                    keeps them, and the size of each of their blocks: empty for outputs computed
     *                    before this coordinator took the job over)
     * @param parallelism how many tasks a member runs at once
     */
    record View(
            List<Member> dataMembers,
            IntFunction<Member> primary,
            Map<Integer, Map<Integer, TaskDone>> done,
            JobPlan plan,
            int parallelism) {}
}
