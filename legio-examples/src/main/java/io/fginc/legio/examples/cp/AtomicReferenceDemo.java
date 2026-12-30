package io.fginc.legio.examples.cp;

import io.fginc.legio.CpGroupInfo;
import io.fginc.legio.LegioNode;
import io.fginc.legio.Member;
import io.fginc.legio.api.Codec;
import io.fginc.legio.api.Legio;
import io.fginc.legio.api.LegioReference;
import io.fginc.legio.api.UnknownOutcomeException;
import io.fginc.legio.examples.Await;
import io.fginc.legio.examples.DemoCluster;
import io.fginc.legio.examples.DemoOutput;
import io.fginc.legio.examples.Demos;
import io.fginc.legio.examples.Expect;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

/**
 * An atomic reference says which price grid is in force: several members publish the next one at the
 * same time and a single one succeeds, also after the Raft leader has stopped.
 *
 * <p>Four nodes, all with {@code cpMemberCount(3)}: three hold the reference with Raft, the fourth
 * uses it without a copy.
 *
 * <p>What you should see: four publications of a first grid, one accepted; the leader stopped; three
 * publications of the second grid, one accepted; a publication based on the first grid refused.
 *
 * <p>Run it: {@code ./gradlew demo -Pdemo=cp-reference}.
 */
public final class AtomicReferenceDemo {

    /** The author makes each publication unique, so that a publisher recognises its own. */
    record Grid(int version, String author) {
        /** Always the same text for the same grid: the reference compares the encoded bytes. */
        static final Codec<Grid> CODEC = Codec.of(grid -> grid.version + ":" + grid.author, text -> {
            int colon = text.indexOf(':');
            return new Grid(Integer.parseInt(text.substring(0, colon)), text.substring(colon + 1));
        });
    }

    private AtomicReferenceDemo() {}

    public static void main(String[] args) throws Exception {
        Demos.main("cp-reference");
    }

    public static void run(DemoOutput out) throws Exception {
        try (DemoCluster cluster = DemoCluster.withSlots(4)) {
            List<LegioNode> nodes = new ArrayList<>();
            for (int slot = 0; slot < 4; slot++) {
                nodes.add(cluster.start(slot, c -> c.cpMemberCount(3)));
            }
            cluster.awaitMembers(4, nodes.toArray(LegioNode[]::new));
            Member leader = Await.value("a leader", () -> leader(nodes));

            out.step("4 members publish the first grid at the same time");
            Expect.that(grid(nodes.getFirst()).get() == null, "no grid yet");
            Grid first = publishTogether(out, nodes, null, 1);

            out.step("the Raft leader " + leader.host() + ":" + leader.port() + " stops");
            LegioNode stopped = nodes.stream()
                    .filter(n -> n.localMember().equals(leader))
                    .findFirst()
                    .orElseThrow();
            stopped.shutdown();
            nodes.remove(stopped);

            out.step("the 3 members left publish the second grid");
            Grid second = publishTogether(out, nodes, first, 2);

            out.step("a publication based on the first grid comes too late");
            boolean late = publish(nodes.getFirst(), first, new Grid(2, "late"));
            out.printf("accepted: %s, in force: %s", late, second);
            Expect.that(!late, "the first grid is no longer the current one");
            Expect.that(second.equals(grid(nodes.getLast()).get()), "the second grid stays in force");
        }
    }

    private static LegioReference<Grid> grid(Legio legio) {
        return legio.atomicReference("price-grid", Grid.CODEC);
    }

    /** Replaces the grid the caller has seen, the same way on a member and on an HTTP client. */
    static boolean publish(Legio legio, Grid seen, Grid next) {
        LegioReference<Grid> grid = grid(legio);
        for (int attempt = 1; ; attempt++) {
            try {
                boolean replaced = grid.compareAndSet(seen, next);
                // Refused after a lost answer: the lost attempt may have made the replacement.
                return replaced || attempt > 1 && next.equals(grid.get());
            } catch (UnknownOutcomeException lost) {
                // Applied once or not at all. Nobody else writes this grid, so it can be sent again.
                if (attempt == 3) {
                    throw lost;
                }
            }
        }
    }

    private static Grid publishTogether(DemoOutput out, List<LegioNode> nodes, Grid seen, int version)
            throws Exception {
        List<Grid> accepted = new ArrayList<>();
        try (var threads = Executors.newVirtualThreadPerTaskExecutor()) {
            List<Future<Grid>> publications = new ArrayList<>();
            for (LegioNode node : nodes) {
                Grid mine = new Grid(version, "member-" + node.localMember().port());
                publications.add(threads.submit(() -> publish(node, seen, mine) ? mine : null));
            }
            for (Future<Grid> publication : publications) {
                if (publication.get() != null) {
                    accepted.add(publication.get());
                }
            }
        }
        out.printf("%d publications, accepted: %s", nodes.size(), accepted);
        Expect.that(accepted.size() == 1, "a single publication accepted");
        for (LegioNode node : nodes) {
            Expect.that(accepted.getFirst().equals(grid(node).get()), "every member reads the accepted grid");
        }
        return accepted.getFirst();
    }

    private static Member leader(List<LegioNode> nodes) {
        return nodes.stream()
                .flatMap(node -> node.cp().groups().stream())
                .filter(group -> group.name().equals("cp-structures"))
                .map(CpGroupInfo::leader)
                .filter(member -> member != null)
                .findFirst()
                .orElse(null);
    }
}
