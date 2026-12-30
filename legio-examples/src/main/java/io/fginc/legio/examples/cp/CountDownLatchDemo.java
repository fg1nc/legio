package io.fginc.legio.examples.cp;

import io.fginc.legio.CpGroupInfo;
import io.fginc.legio.LegioNode;
import io.fginc.legio.Member;
import io.fginc.legio.api.Legio;
import io.fginc.legio.api.LegioCountDownLatch;
import io.fginc.legio.examples.Await;
import io.fginc.legio.examples.DemoCluster;
import io.fginc.legio.examples.DemoOutput;
import io.fginc.legio.examples.Demos;
import io.fginc.legio.examples.Expect;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

/**
 * A count down latch holds back the nightly report until the three loads it needs are done, on whatever
 * members they run, also when the Raft leader stops in the middle.
 *
 * <p>Four nodes, all with {@code cpMemberCount(3)}: three hold the count with Raft, the fourth uses it
 * without a copy.
 *
 * <p>What you should see: every member waits, then goes on once the third load has counted; the same with
 * another leader the night after; the last night a load never counts, and the wait ends at its limit.
 *
 * <p>Run it: {@code ./gradlew demo -Pdemo=cp-latch}.
 */
public final class CountDownLatchDemo {

    private static final List<String> LOADS = List.of("prices", "trades", "positions");

    private CountDownLatchDemo() {}

    public static void main(String[] args) throws Exception {
        Demos.main("cp-latch");
    }

    public static void run(DemoOutput out) throws Exception {
        try (DemoCluster cluster = DemoCluster.withSlots(4);
                var threads = Executors.newVirtualThreadPerTaskExecutor()) {
            List<LegioNode> nodes = new ArrayList<>();
            for (int slot = 0; slot < 4; slot++) {
                nodes.add(cluster.start(slot, c -> c.cpMemberCount(3)));
            }
            cluster.awaitMembers(4, nodes.toArray(LegioNode[]::new));
            Member leader = Await.value("a leader", () -> leader(nodes));

            out.step("first night: 4 members wait for 3 loads");
            Expect.that(loads(nodes.getFirst(), "monday").trySetCount(LOADS.size()), "the count is set once");
            Expect.that(!loads(nodes.getLast(), "monday").trySetCount(9), "and nobody changes it");
            List<Future<Boolean>> waiting = waitEverywhere(threads, nodes, "monday");
            for (int i = 0; i < LOADS.size(); i++) {
                load(out, nodes.get(i), "monday", LOADS.get(i));
            }
            goOn(out, waiting);

            out.step("second night: the Raft leader " + leader.host() + ":" + leader.port() + " stops meanwhile");
            LegioNode stopped = nodes.stream()
                    .filter(n -> n.localMember().equals(leader))
                    .findFirst()
                    .orElseThrow();
            nodes.remove(stopped);
            loads(nodes.getFirst(), "tuesday").trySetCount(LOADS.size());
            waiting = waitEverywhere(threads, nodes, "tuesday");
            load(out, stopped, "tuesday", LOADS.get(0));
            stopped.shutdown();
            load(out, nodes.get(0), "tuesday", LOADS.get(1));
            load(out, nodes.get(1), "tuesday", LOADS.get(2));
            goOn(out, waiting);

            out.step("third night: a load fails and never counts");
            LegioCountDownLatch wednesday = loads(nodes.getFirst(), "wednesday");
            wednesday.trySetCount(LOADS.size());
            load(out, nodes.get(0), "wednesday", LOADS.get(0));
            load(out, nodes.get(1), "wednesday", LOADS.get(1));
            boolean complete = wednesday.await(Duration.ofMillis(500));
            out.printf("complete after 500 ms: %s, still missing: %d", complete, wednesday.getCount());
            Expect.that(!complete && wednesday.getCount() == 1, "the limit ends the wait, one load is missing");
        }
    }

    /** One name per night: a load that is late can then only count for its own night. */
    private static LegioCountDownLatch loads(Legio legio, String night) {
        return legio.countDownLatch("loads-" + night);
    }

    /** What a load does once its work is done, the same way on a member and on an HTTP client. */
    private static void load(DemoOutput out, LegioNode node, String night, String name) {
        LegioCountDownLatch loads = loads(node, night);
        loads.countDown();
        out.printf("%s loaded by member %d, %d left", name, node.localMember().port(), loads.getCount());
    }

    private static List<Future<Boolean>> waitEverywhere(ExecutorService threads, List<LegioNode> nodes, String night) {
        List<Future<Boolean>> waiting = new ArrayList<>();
        for (LegioNode node : nodes) {
            waiting.add(threads.submit(() -> loads(node, night).await(Duration.ofMinutes(1))));
        }
        return waiting;
    }

    private static void goOn(DemoOutput out, List<Future<Boolean>> waiting) throws Exception {
        for (Future<Boolean> member : waiting) {
            Expect.that(member.get(), "every member goes on");
        }
        out.printf("%d members start their report", waiting.size());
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
