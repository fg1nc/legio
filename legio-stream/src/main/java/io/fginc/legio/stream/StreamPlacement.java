package io.fginc.legio.stream;

import io.fginc.legio.Member;
import io.fginc.legio.stream.api.StreamRuntime;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Where the subtasks of a stream job run, and which subtask of the source reads which split.
 *
 * <ul>
 *   <li>A split keeps its subtask from one deployment to the next, so that the subtask's snapshot
 *       holds its position; a new split goes to the subtask on a member it prefers, else to the
 *       subtask with the fewest splits.</li>
 *   <li>A source subtask runs on the member its splits prefer most; the others, and the keyed
 *       subtasks, keep their member while it stays, else go to the member with the fewest subtasks.</li>
 * </ul>
 */
final class StreamPlacement {

    private StreamPlacement() {}

    /**
     * Where each subtask runs and which subtask reads each split.
     *
     * @param members     the stream workers to use, in a stable order
     * @param parallelism subtasks per operator
     * @param splits      the source's splits, in a stable order
     * @param previous    the members of the last deployment, per operator (uuids); empty for the first
     * @param assigned    split id → source subtask of the last deployment
     */
    static Placement place(
            List<Member> members,
            int[] parallelism,
            List<StreamRuntime.Split> splits,
            List<List<String>> previous,
            Map<String, Integer> assigned) {
        if (members.isEmpty()) {
            throw new IllegalStateException("No stream worker to run the stream");
        }
        Map<String, Integer> load = new LinkedHashMap<>();
        members.forEach(m -> load.put(m.uuid(), 0));
        int sources = parallelism[0];

        // Splits that keep their subtask, then the others by preference.
        Map<String, Integer> assignment = new LinkedHashMap<>();
        int[] splitsPer = new int[sources];
        List<StreamRuntime.Split> fresh = new ArrayList<>();
        for (StreamRuntime.Split split : splits) {
            Integer index = assigned.get(split.id());
            if (index != null && index < sources) {
                assignment.put(split.id(), index);
                splitsPer[index]++;
            } else {
                fresh.add(split);
            }
        }

        // Source subtasks: the member most preferred by their splits, else their last one.
        List<List<String>> placement = new ArrayList<>();
        String[] sourceMembers = new String[sources];
        for (int i = 0; i < sources; i++) {
            Map<String, Integer> votes = new HashMap<>();
            for (StreamRuntime.Split split : splits) {
                if (Integer.valueOf(i).equals(assignment.get(split.id()))) {
                    String m = preferred(split, members);
                    if (m != null) {
                        votes.merge(m, 1, Integer::sum);
                    }
                }
            }
            String chosen = votes.entrySet().stream()
                    .max(Map.Entry.<String, Integer>comparingByValue()
                            .thenComparing(Map.Entry.comparingByKey(Comparator.reverseOrder())))
                    .map(Map.Entry::getKey)
                    .orElse(null);
            if (chosen == null) {
                chosen = previousMember(previous, 0, i, load);
            }
            sourceMembers[i] = chosen;
            if (chosen != null) {
                load.merge(chosen, 1, Integer::sum);
            }
        }
        // Fresh splits: to a subtask on a member they prefer, else the subtask with the fewest splits.
        Map<String, Integer> demand = new LinkedHashMap<>();
        for (StreamRuntime.Split split : fresh) {
            String m = preferred(split, members);
            if (m != null) {
                demand.merge(m, 1, Integer::sum);
            }
        }
        for (int i = 0; i < sources; i++) {
            if (sourceMembers[i] == null && splitsPer[i] == 0) {
                String wanted = demand.entrySet().stream()
                        .filter(e -> e.getValue() > 0)
                        .max(Map.Entry.<String, Integer>comparingByValue().thenComparing(e -> -load.get(e.getKey())))
                        .map(Map.Entry::getKey)
                        .orElse(null);
                if (wanted != null) {
                    sourceMembers[i] = wanted;
                    load.merge(wanted, 1, Integer::sum);
                    demand.merge(wanted, -1, Integer::sum);
                }
            }
        }
        for (int i = 0; i < sources; i++) {
            if (sourceMembers[i] == null) {
                sourceMembers[i] = leastLoaded(load);
                load.merge(sourceMembers[i], 1, Integer::sum);
            }
        }
        for (StreamRuntime.Split split : fresh) {
            String m = preferred(split, members);
            int best = -1;
            for (int i = 0; i < sources; i++) {
                boolean onPreferred = m != null && m.equals(sourceMembers[i]);
                boolean bestOnPreferred = best >= 0 && m != null && m.equals(sourceMembers[best]);
                if (best < 0
                        || (onPreferred && !bestOnPreferred)
                        || (onPreferred == bestOnPreferred && splitsPer[i] < splitsPer[best])) {
                    best = i;
                }
            }
            assignment.put(split.id(), best);
            splitsPer[best]++;
        }
        placement.add(List.of(sourceMembers));

        // Keyed subtasks: their last member while it stays, else the least loaded.
        for (int op = 1; op < parallelism.length; op++) {
            String[] chosen = new String[parallelism[op]];
            for (int i = 0; i < chosen.length; i++) {
                chosen[i] = previousMember(previous, op, i, load);
                if (chosen[i] != null) {
                    load.merge(chosen[i], 1, Integer::sum);
                }
            }
            for (int i = 0; i < chosen.length; i++) {
                if (chosen[i] == null) {
                    chosen[i] = leastLoaded(load);
                    load.merge(chosen[i], 1, Integer::sum);
                }
            }
            placement.add(List.of(chosen));
        }
        return new Placement(placement, assignment);
    }

    /**
     * Where the subtasks run, per operator (uuids), and split id → source subtask.
     */
    record Placement(List<List<String>> members, Map<String, Integer> assignment) {}

    /** The first member {@code split} prefers that is among {@code members}: by uuid, host:port or host. */
    static String preferred(StreamRuntime.Split split, List<Member> members) {
        for (String wanted : split.preferred()) {
            for (Member m : members) {
                if (wanted.equals(m.uuid()) || wanted.equals(m.host() + ":" + m.port())) {
                    return m.uuid();
                }
            }
            for (Member m : members) {
                if (wanted.equals(m.host())) {
                    return m.uuid();
                }
            }
        }
        return null;
    }

    private static String previousMember(List<List<String>> previous, int op, int index, Map<String, Integer> load) {
        if (op < previous.size() && index < previous.get(op).size()) {
            String uuid = previous.get(op).get(index);
            if (load.containsKey(uuid)) {
                return uuid;
            }
        }
        return null;
    }

    private static String leastLoaded(Map<String, Integer> load) {
        String best = null;
        for (Map.Entry<String, Integer> e : load.entrySet()) {
            if (best == null || e.getValue() < load.get(best)) {
                best = e.getKey();
            }
        }
        return best;
    }
}
