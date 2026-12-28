package io.fginc.legio.raft;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * Looks inside the Raft groups of a simulation, and checks the safety properties of Raft over every
 * copy of a group, as often as the test calls {@link #check}:
 *
 * <ul>
 *   <li>election safety: at most one leader per term;</li>
 *   <li>log matching: two logs holding an entry of the same term at the same index hold the same
 *       entries up to it;</li>
 *   <li>leader completeness, as seen from outside: an entry once committed (by any member's commit
 *       index) stays, the same, in every log that holds its index, and every later leader holds it;</li>
 *   <li>state machine safety: two copies that applied the same index reached the same state (the
 *       {@link ChainMachine.Oracle} checks it at each apply).</li>
 * </ul>
 */
public final class RaftProbe {

    private final Map<Long, String> leaders = new HashMap<>();
    private final Map<Long, LogEntry> committed = new HashMap<>();
    private final List<String> violations = new ArrayList<>();
    private final ChainMachine.Oracle oracle;

    public RaftProbe(ChainMachine.Oracle oracle) {
        this.oracle = oracle;
    }

    /** Checks every copy in {@code groups}, crashed ones included (as they were when they stopped). */
    public void check(List<RaftGroup> groups) {
        List<RaftNode> nodes = groups.stream().map(g -> (RaftNode) g).toList();
        for (RaftNode n : nodes) {
            String id = raftId(n);
            if (n.role() == RaftNode.Role.LEADER) {
                String other = leaders.putIfAbsent(n.term(), id);
                if (other != null && !other.equals(id)) {
                    violations.add("two leaders at term " + n.term() + ": " + other + " and " + id);
                }
            }
            long base = n.logBase();
            List<LogEntry> entries = n.entries();
            long commit = Math.min(n.commitIndex(), base + entries.size());
            for (long i = base + 1; i <= commit; i++) {
                LogEntry e = entries.get((int) (i - base - 1));
                LogEntry known = committed.putIfAbsent(i, e);
                if (known != null && !known.equals(e)) {
                    violations.add("committed entry " + i + " differs on " + id);
                }
            }
        }
        for (RaftNode n : nodes) {
            long base = n.logBase();
            List<LogEntry> entries = n.entries();
            for (int k = 0; k < entries.size(); k++) {
                LogEntry known = committed.get(base + 1 + k);
                if (known != null && !known.equals(entries.get(k)) && n.commitIndex() >= base + 1 + k) {
                    violations.add("committed entry " + (base + 1 + k) + " replaced on " + raftId(n));
                }
            }
            if (n.role() == RaftNode.Role.LEADER) {
                for (Map.Entry<Long, LogEntry> c : committed.entrySet()) {
                    long i = c.getKey();
                    if (n.term() <= c.getValue().term()) {
                        continue;
                    }
                    if (i > base
                            && i <= base + entries.size()
                            && !entries.get((int) (i - base - 1)).equals(c.getValue())) {
                        violations.add("leader " + raftId(n) + " at term " + n.term() + " lacks committed entry " + i);
                    }
                    if (i > base + entries.size()) {
                        violations.add("leader " + raftId(n) + " at term " + n.term() + " misses committed entry " + i);
                    }
                }
            }
        }
        for (int a = 0; a < nodes.size(); a++) {
            for (int b = a + 1; b < nodes.size(); b++) {
                logMatching(nodes.get(a), nodes.get(b));
            }
        }
        violations.addAll(oracle.violations());
        if (!violations.isEmpty()) {
            throw new AssertionError("Raft safety violated: " + violations);
        }
    }

    private void logMatching(RaftNode a, RaftNode b) {
        long baseA = a.logBase();
        long baseB = b.logBase();
        List<LogEntry> ea = a.entries();
        List<LogEntry> eb = b.entries();
        long from = Math.max(baseA, baseB) + 1;
        long to = Math.min(baseA + ea.size(), baseB + eb.size());
        boolean matched = false;
        for (long i = to; i >= from; i--) {
            LogEntry x = ea.get((int) (i - baseA - 1));
            LogEntry y = eb.get((int) (i - baseB - 1));
            if (!matched && x.term() == y.term()) {
                matched = true;
            }
            if (matched && !x.equals(y)) {
                violations.add(
                        "logs of " + raftId(a) + " and " + raftId(b) + " differ at " + i + " below a common entry");
                return;
            }
        }
    }

    // --- inside one copy ---

    public static String raftId(RaftGroup group) {
        return ((RaftNode) group).status().name() + "@" + ((RaftNode) group).toString();
    }

    public static String role(RaftGroup group) {
        return ((RaftNode) group).status().role();
    }

    public static boolean leading(RaftGroup group) {
        return ((RaftNode) group).isLeader();
    }

    public static long term(RaftGroup group) {
        return ((RaftNode) group).term();
    }

    public static long commitIndex(RaftGroup group) {
        return ((RaftNode) group).commitIndex();
    }

    public static long lastApplied(RaftGroup group) {
        return ((RaftNode) group).lastApplied();
    }

    /** Commands still in this copy's log, including those loaded when the copy restarted. */
    public static List<LogEntry> commands(RaftGroup group) {
        return ((RaftNode) group)
                .entries().stream()
                        .filter(entry -> entry.kind() == LogEntry.COMMAND)
                        .toList();
    }

    /** The index of the last entry of this copy's log. */
    public static long lastIndex(RaftGroup group) {
        RaftNode n = (RaftNode) group;
        return n.logBase() + n.entries().size();
    }

    /** The term of the last entry of this copy's log, 0 when it holds none after its base. */
    public static long lastTerm(RaftGroup group) {
        List<LogEntry> entries = ((RaftNode) group).entries();
        return entries.isEmpty() ? 0 : entries.getLast().term();
    }

    public static long snapshotIndex(RaftGroup group) {
        return ((RaftNode) group).snapshotIndex();
    }

    /** The Raft ids of the group's CP members as this copy knows them. */
    public static List<String> peers(RaftGroup group) {
        return ((RaftNode) group).peers().stream().map(Peer::id).toList();
    }

    /** The identifier of the formation this member joined, as a copy or not; null when none. */
    public static String formation(RaftGroup group) {
        return ((RaftNode) group).formation();
    }

    /** The Raft id of the member holding this copy. */
    public static String selfId(RaftGroup group) {
        return ((RaftNode) group).selfId();
    }

    /** The state of this copy's state machine; null when it holds none. */
    public static byte[] state(RaftGroup group) {
        return ((RaftNode) group).stateSnapshot();
    }
}
