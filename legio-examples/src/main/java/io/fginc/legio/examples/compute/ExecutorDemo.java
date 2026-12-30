package io.fginc.legio.examples.compute;

import io.fginc.legio.ClusterExecutor;
import io.fginc.legio.LegioMap;
import io.fginc.legio.LegioNode;
import io.fginc.legio.Member;
import io.fginc.legio.PartitionMapper;
import io.fginc.legio.TaskContext;
import io.fginc.legio.examples.DemoCluster;
import io.fginc.legio.examples.DemoOutput;
import io.fginc.legio.examples.Demos;
import io.fginc.legio.examples.Expect;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;

/**
 * Distributed compute with {@link ClusterExecutor}: tasks ({@code Mandatum}, a serializable lambda
 * given a {@link TaskContext}) run on the configured workers. There is no driver: any
 * member submits, here a lite member, which also runs tasks.
 *
 * <p>What you should see: {@code submit} spreading tasks over the three workers; a task run on
 * the owner of a key, reading it from its own memory; a broadcast counting each member's keys; a
 * map/reduce summing 10,000 scores where they live, only one result per partition crossing the network.
 *
 * <p>Run it: {@code ./gradlew demo -Pdemo=compute}.
 */
public final class ExecutorDemo {

    private static final int PLAYERS = 10_000;

    /** A task's result: results travel in Legio's compact format, like map values. */
    record Owned(Member owner, int score, boolean ownerHoldsTheKey) {}

    private ExecutorDemo() {}

    public static void main(String[] args) throws Exception {
        Demos.main("compute");
    }

    public static void run(DemoOutput out) throws Exception {
        try (DemoCluster cluster = DemoCluster.withSlots(3)) {
            LegioNode data1 = cluster.start(0);
            LegioNode data2 = cluster.start(1);
            LegioNode app = cluster.start(2, config -> config.liteMember(true));
            cluster.awaitMembers(3, data1, data2, app);

            Map<String, Integer> scores = app.memberMap("scores");
            long expectedTotal = 0;
            for (int i = 0; i < PLAYERS; i++) {
                int score = (i * 7919) % 1000;
                scores.put("player-" + i, score);
                expectedTotal += score;
            }
            ClusterExecutor executor = app.executor();

            out.step("submit: 4 tasks from the lite member, spread over the three workers");
            List<CompletableFuture<Member>> where = new ArrayList<>();
            for (int i = 0; i < 4; i++) {
                where.add(executor.submit(TaskContext::member));
            }
            for (CompletableFuture<Member> member : where) {
                out.println("  ran on " + member.join());
            }
            Expect.that(
                    where.stream().map(CompletableFuture::join).distinct().count() == 3,
                    "all three executors ran tasks");

            out.step("submitToKeyOwner: run where the key lives, read it without a network call");
            Owned owned = executor.submitToKeyOwner("scores", "player-42", ctx -> {
                        LegioMap<String, Integer> local = ctx.map("scores");
                        return new Owned(
                                ctx.member(),
                                local.get("player-42"),
                                local.localKeySet().contains("player-42"));
                    })
                    .join();
            out.printf(
                    "player-42 = %d, read on its owner %s (key in its local key set: %s)",
                    owned.score(), owned.owner(), owned.ownerHoldsTheKey());
            Expect.that(owned.ownerHoldsTheKey(), "the task ran on the key's primary");

            out.step("submitToMembers: only the members that store data, chosen by their role");
            Map<Member, CompletableFuture<Integer>> storing = executor.submitToMembers(
                    info -> !info.member().lite(),
                    ctx -> ctx.map("scores").localKeySet().size());
            storing.forEach((member, keys) -> out.printf("  %s: %,d keys", member, keys.join()));
            Expect.that(
                    storing.keySet().equals(Set.of(data1.localMember(), data2.localMember())),
                    "the lite member is left out");

            out.step("broadcast: each data member counts the keys it is primary for");
            Map<Member, CompletableFuture<Integer>> counts =
                    executor.broadcast(ctx -> ctx.map("scores").localKeySet().size());
            int counted = 0;
            for (Map.Entry<Member, CompletableFuture<Integer>> count : counts.entrySet()) {
                out.printf("  %s: %,d keys", count.getKey(), count.getValue().join());
                counted += count.getValue().join();
            }
            Expect.that(
                    counts.size() == 3 && counts.get(app.localMember()).join() == 0 && counted == PLAYERS,
                    "2 data members hold the " + PLAYERS + " keys");

            out.step("aggregate: map/reduce, summed on each partition's primary, reduced here");
            PartitionMapper<String, Integer, Long> sum =
                    entries -> entries.mapToLong(Map.Entry::getValue).sum();
            long start = System.nanoTime();
            long total = executor.aggregate("scores", sum, Long::sum).join();
            out.printf(
                    "total of %,d scores: %,d in %d ms; only the per-partition sums crossed the network",
                    PLAYERS, total, (System.nanoTime() - start) / 1_000_000);
            Expect.that(total == expectedTotal, "the map/reduce counts every entry once");
        }
    }
}
