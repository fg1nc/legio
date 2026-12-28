package io.fginc.legio.dataset;

import io.fginc.legio.Member;
import io.fginc.legio.dataset.api.JobPlan;
import io.fginc.legio.dataset.api.JobPlan.ShuffleOutput;
import io.fginc.legio.dataset.api.JobPlan.Stage;
import io.fginc.legio.dataset.api.SplitRecords;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Runs each task where its input already is, so that as few bytes as possible cross the network.
 *
 * <ul>
 *   <li>A partition read from maps prefers its primary and falls back to another eligible worker.</li>
 *   <li>A partition read from shuffles runs on the member that keeps the most bytes of it in its map
 *       outputs ({@link TaskDone#sizes()}). Ties go to the partition's primary, then to the member
 *       that comes first in the view.</li>
 *   <li>When those sizes are unknown (the coordinator took the job over), a partition of shuffles
 *       spread {@linkplain JobPlan.Partitioning#likeMaps() like the maps} runs on its primary: map
 *       tasks that read a map and keep the keys write their partition {@code p} there, and a result
 *       saved to a map is then written without a network hop.</li>
 *   <li>A split of an external source runs on a member its record names
 *       ({@link SplitRecords}), if one is in the view.</li>
 *   <li>Other partitions (slices, empty partitions, hash shuffles of unknown sizes) go to the least
 *       loaded members, evenly.</li>
 * </ul>
 *
 * <p>Locality never overloads a member: in one round, a member takes at most {@value #LOAD_FACTOR}
 * times its even share of the partitions that are not read from maps; the partitions past that go to
 * the next member holding their bytes, or to the least loaded. The partitions with the most bytes
 * at stake are placed first. Each member's partitions are cut into at most
 * {@link TaskPlacement.View#parallelism()} tasks, as with {@link DefaultPlacement}.
 */
public final class LocalityPlacement implements TaskPlacement {

    /** How many times its even share of a round's partitions a member takes at most for locality. */
    static final int LOAD_FACTOR = 2;

    @Override
    public List<Assignment> assign(Stage stage, List<Integer> partitions, View view) {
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
        } else if (!view.dataMembers().isEmpty() && !partitions.isEmpty()) {
            byMember = spread(stage, partitions, view);
        }
        List<Assignment> assignments = new ArrayList<>();
        byMember.forEach((member, owned) -> {
            owned.sort(null);
            int tasks = Math.min(Math.max(1, view.parallelism()), owned.size());
            for (int t = 0; t < tasks; t++) {
                List<Integer> chunk = owned.subList(owned.size() * t / tasks, owned.size() * (t + 1) / tasks);
                assignments.add(new Assignment(
                        member, chunk.stream().mapToInt(Integer::intValue).toArray()));
            }
        });
        return assignments;
    }

    /** Partitions not read from maps, placed by where their bytes are, within each member's share. */
    private static Map<Member, List<Integer>> spread(Stage stage, List<Integer> partitions, View view) {
        List<Member> members = view.dataMembers();
        Map<String, Member> alive = new LinkedHashMap<>();
        members.forEach(m -> alive.put(m.uuid(), m));
        int cap = Math.max(1, (LOAD_FACTOR * partitions.size() + members.size() - 1) / members.size());

        List<Preference> preferences = new ArrayList<>(partitions.size());
        for (int p : partitions) {
            preferences.add(preference(stage, p, view, alive));
        }
        // The partitions with the most bytes at stake choose first; equal ones keep their order.
        preferences.sort(Comparator.comparingLong(Preference::bytes).reversed());

        Map<Member, List<Integer>> byMember = new LinkedHashMap<>();
        Map<Member, Integer> load = new HashMap<>();
        List<Integer> anywhere = new ArrayList<>();
        for (Preference preference : preferences) {
            Member chosen = null;
            for (Member m : preference.members()) {
                if (load.getOrDefault(m, 0) < cap) {
                    chosen = m;
                    break;
                }
            }
            if (chosen == null) {
                anywhere.add(preference.partition());
            } else {
                load.merge(chosen, 1, Integer::sum);
                byMember.computeIfAbsent(chosen, m -> new ArrayList<>()).add(preference.partition());
            }
        }
        anywhere.sort(null);
        for (int p : anywhere) {
            Member least = members.getFirst();
            for (Member m : members) {
                if (load.getOrDefault(m, 0) < load.getOrDefault(least, 0)) {
                    least = m;
                }
            }
            load.merge(least, 1, Integer::sum);
            byMember.computeIfAbsent(least, m -> new ArrayList<>()).add(p);
        }
        return byMember;
    }

    /** Where partition {@code p} of {@code stage} would rather run, best first. */
    private static Preference preference(Stage stage, int p, View view, Map<String, Member> alive) {
        Map<String, Long> held = new HashMap<>();
        boolean known = false;
        boolean likeMaps = !stage.shufflesRead().isEmpty();
        for (int shuffle : stage.shufflesRead()) {
            Stage writer = view.plan().writerOf(shuffle);
            likeMaps &= ((ShuffleOutput) writer.output()).partitioning().likeMaps();
            for (TaskDone output :
                    view.done().getOrDefault(writer.id(), Map.of()).values()) {
                if (output.sizes().length > p) {
                    known = true;
                    if (output.sizes()[p] > 0) {
                        held.merge(output.member().uuid(), output.sizes()[p], Long::sum);
                    }
                }
            }
        }
        Member primary = view.primary().apply(p);
        String primaryId = primary == null ? null : primary.uuid();
        if (!known) {
            if (likeMaps && primaryId != null && alive.containsKey(primaryId)) {
                return new Preference(p, 0, List.of(alive.get(primaryId)));
            }
            // A split of an external source may name the members that read it best.
            List<Member> named = SplitRecords.preferred(stage, p, alive.values());
            return new Preference(p, named.isEmpty() ? 0 : 1, named);
        }
        List<Member> ranked = new ArrayList<>();
        long total = 0;
        for (Member m : alive.values()) {
            long bytes = held.getOrDefault(m.uuid(), 0L);
            if (bytes > 0) {
                ranked.add(m);
                total += bytes;
            }
        }
        // Stable sort: equal holders keep the view's order, after the primary.
        ranked.sort(Comparator.<Member>comparingLong(m -> held.get(m.uuid()))
                .reversed()
                .thenComparing(m -> !m.uuid().equals(primaryId)));
        return new Preference(p, total, ranked);
    }

    /** The members partition {@code partition} would rather run on, and the bytes of its input. */
    private record Preference(int partition, long bytes, List<Member> members) {}
}
