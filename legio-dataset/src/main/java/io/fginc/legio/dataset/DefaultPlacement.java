package io.fginc.legio.dataset;

import io.fginc.legio.Member;
import io.fginc.legio.dataset.api.JobPlan;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Partitions read from maps run on their primary; the others are spread evenly over the data
 * members, in contiguous ranges. Each member's partitions are cut into at most
 * {@link View#parallelism()} tasks.
 *
 * <p>It ignores where shuffle outputs are: a baseline, and a fallback for a placement of one's own.
 * A node places its tasks with {@link LocalityPlacement}.
 */
public final class DefaultPlacement implements TaskPlacement {

    @Override
    public List<Assignment> assign(JobPlan.Stage stage, List<Integer> partitions, View view) {
        Map<Member, List<Integer>> byMember = new LinkedHashMap<>();
        if (stage.readsMaps()) {
            for (int p : partitions) {
                Member primary = view.primary().apply(p);
                if (primary != null && !view.dataMembers().isEmpty()) {
                    if (!view.dataMembers().contains(primary))
                        primary = view.dataMembers().get(p % view.dataMembers().size());
                    byMember.computeIfAbsent(primary, m -> new ArrayList<>()).add(p);
                }
            }
        } else if (!view.dataMembers().isEmpty()) {
            List<Member> members = view.dataMembers();
            for (int i = 0; i < partitions.size(); i++) {
                Member member = members.get((int) ((long) i * members.size() / partitions.size()));
                byMember.computeIfAbsent(member, m -> new ArrayList<>()).add(partitions.get(i));
            }
        }
        List<Assignment> assignments = new ArrayList<>();
        byMember.forEach((member, owned) -> {
            int tasks = Math.min(Math.max(1, view.parallelism()), owned.size());
            for (int t = 0; t < tasks; t++) {
                List<Integer> chunk = owned.subList(owned.size() * t / tasks, owned.size() * (t + 1) / tasks);
                assignments.add(new Assignment(
                        member, chunk.stream().mapToInt(Integer::intValue).toArray()));
            }
        });
        return assignments;
    }
}
