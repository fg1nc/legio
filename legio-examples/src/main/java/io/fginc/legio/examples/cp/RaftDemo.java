package io.fginc.legio.examples.cp;

import io.fginc.legio.CpGroupInfo;
import io.fginc.legio.LegioNode;
import io.fginc.legio.Member;
import io.fginc.legio.examples.Await;
import io.fginc.legio.examples.DemoCluster;
import io.fginc.legio.examples.DemoOutput;
import io.fginc.legio.examples.Demos;
import io.fginc.legio.examples.Expect;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Optional;

/**
 * The CP subsystem's Raft groups: three CP members elect a leader and replicate a log; when the
 * leader goes away, the two others elect a new one in a higher term, keep every committed entry, and
 * take the next member of the cluster as third CP member.
 *
 * <p>Five nodes, all with {@code cpMemberCount(3)} ({@code LEGIO_CP_MEMBERS=3}): the first three to
 * join are the CP members and hold the groups; the two others hold no copy, and every operation they
 * make is forwarded to the leader.
 *
 * <p>What you should see: the {@code metadata} group as each node sees it ({@code legio.cp().groups()}),
 * one LEADER and two FOLLOWERs; after the leader stops, a new LEADER in a higher term, a commit index
 * that did not go back, and a former non-CP member among the three CP members.
 *
 * <p>Run it: {@code ./gradlew demo -Pdemo=cp-raft}.
 */
public final class RaftDemo {

    private static final String GROUP = "metadata";

    private RaftDemo() {}

    public static void main(String[] args) throws Exception {
        Demos.main("cp-raft");
    }

    public static void run(DemoOutput out) throws Exception {
        try (DemoCluster cluster = DemoCluster.withSlots(5)) {
            List<LegioNode> nodes = new ArrayList<>();
            for (int slot = 0; slot < 5; slot++) {
                nodes.add(cluster.start(slot, c -> c.cpMemberCount(3)));
            }
            cluster.awaitMembers(5, nodes.toArray(LegioNode[]::new));

            out.step("5 members, 3 of them CP members: the CP members elect a leader");
            CpGroupInfo before = awaitLeader(nodes, -1);
            print(out, nodes);
            Expect.that(before.members().size() == 3, "3 CP members hold the group");
            long committed = before.commitIndex();

            LegioNode leader = node(nodes, before.leader());
            out.step("the leader " + name(before.leader()) + " stops, in term " + before.term());
            leader.shutdown();
            nodes.remove(leader);

            out.step("the two other CP members elect a new leader, then take a third CP member");
            CpGroupInfo after = Await.value("a new leader with 3 CP members", () -> {
                CpGroupInfo info = leader(nodes, before.term());
                return info != null
                                && info.members().size() == 3
                                && !info.members().contains(before.leader())
                        ? info
                        : null;
            });
            print(out, nodes);
            out.printf(
                    "term %d -> %d, commit index %d -> %d",
                    before.term(), after.term(), committed, after.commitIndex());
            Expect.that(after.term() > before.term(), "the new leader has a higher term");
            Expect.that(after.commitIndex() >= committed, "no committed entry lost");
            Expect.that(
                    !before.members().containsAll(after.members()),
                    "a former non-CP member replaced the stopped leader");
        }
    }

    /** The group as the leader sees it, once every node agrees on a leader of a term above {@code term}. */
    private static CpGroupInfo awaitLeader(List<LegioNode> nodes, long term) {
        return Await.value("a leader in a term above " + term, () -> leader(nodes, term));
    }

    /**
     * The group as its leader sees it if every CP member follows a leader of a term above {@code
     * term} and applied what it committed; null otherwise.
     */
    private static CpGroupInfo leader(List<LegioNode> nodes, long term) {
        List<CpGroupInfo> groups =
                nodes.stream().map(RaftDemo::group).flatMap(Optional::stream).toList();
        Optional<CpGroupInfo> leading =
                groups.stream().filter(CpGroupInfo::leading).findFirst();
        if (groups.size() < nodes.size() || leading.isEmpty() || leading.get().term() <= term) {
            return null;
        }
        Member leader = leading.get().leader();
        boolean agreed = groups.stream()
                .filter(g -> !g.role().equals("NONE"))
                .allMatch(g -> leader.equals(g.leader())
                        && g.term() == leading.get().term()
                        && g.appliedIndex() >= leading.get().commitIndex());
        return agreed ? leading.get() : null;
    }

    private static Optional<CpGroupInfo> group(LegioNode node) {
        return node.cp().groups().stream().filter(g -> g.name().equals(GROUP)).findFirst();
    }

    private static LegioNode node(List<LegioNode> nodes, Member member) {
        return nodes.stream()
                .filter(n -> n.localMember().equals(member))
                .findFirst()
                .orElseThrow();
    }

    private static void print(DemoOutput out, List<LegioNode> nodes) {
        out.printf("%-22s %-9s %4s %-22s %6s %7s", "member", "role", "term", "leader", "commit", "applied");
        for (LegioNode node : nodes) {
            group(node)
                    .ifPresent(g -> out.printf(
                            "%-22s %-9s %4d %-22s %6d %7d",
                            name(node.localMember()),
                            g.role(),
                            g.term(),
                            g.leader() == null ? "-" : name(g.leader()),
                            g.commitIndex(),
                            g.appliedIndex()));
        }
    }

    private static String name(Member member) {
        return String.format(Locale.ROOT, "%s:%d", member.host(), member.port());
    }
}
