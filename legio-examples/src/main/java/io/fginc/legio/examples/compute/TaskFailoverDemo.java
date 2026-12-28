package io.fginc.legio.examples.compute;

import io.fginc.legio.ClusterExecutor;
import io.fginc.legio.LegioMap;
import io.fginc.legio.LegioNode;
import io.fginc.legio.Member;
import io.fginc.legio.TaskContext;
import io.fginc.legio.examples.Await;
import io.fginc.legio.examples.ChildNode;
import io.fginc.legio.examples.DemoCluster;
import io.fginc.legio.examples.DemoOutput;
import io.fginc.legio.examples.Demos;
import io.fginc.legio.examples.Expect;
import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

/**
 * A task survives the death of its member: when the member running a task leaves the cluster,
 * {@code submit} runs the task again on another member and {@code submitToKeyOwner} on the key's new
 * primary. A task therefore runs <em>at least once</em>, possibly twice: make it idempotent.
 *
 * <p>Three nodes: two in this JVM, the third in a JVM of its own, killed with {@code kill -9} while
 * it runs the task. The task counts its attempts in a map entry stored with the key, so the second
 * attempt knows it is one.
 *
 * <p>What you should see: attempt 1 running on node 3; node 3 killed; attempt 2 finishing on the
 * key's new primary, and the caller's future completing with its result.
 *
 * <p>Run it: {@code ./gradlew demo -Pdemo=failover}.
 */
public final class TaskFailoverDemo {

    private TaskFailoverDemo() {}

    public static void main(String[] args) throws Exception {
        Demos.main("failover");
    }

    public static void run(DemoOutput out) throws Exception {
        try (DemoCluster cluster = DemoCluster.withSlots(3)) {
            LegioNode node1 = cluster.start(0);
            LegioNode node2 = cluster.start(1);
            ChildNode node3 = cluster.startInChildJvm(2);
            cluster.awaitMembers(3, node1, node2);
            ClusterExecutor executor = node1.executor();

            out.step("find a key whose primary is node 3 (port " + node3.port() + ")");
            String key = null;
            for (int i = 0; key == null; i++) {
                Member owner = executor.submitToKeyOwner("jobs", "job-" + i, TaskContext::member)
                        .join();
                if (node3.is(owner)) {
                    key = "job-" + i;
                }
            }
            out.println(key + " belongs to node 3");

            out.step("submitToKeyOwner(" + key + "): a long task starts on node 3");
            String job = key;
            CompletableFuture<String> result = executor.submitToKeyOwner("jobs", job, ctx -> {
                // Same key, so same partition: the counter lives on the same primary, with its backup.
                LegioMap<String, Integer> attempts = ctx.map("attempts");
                int attempt = attempts.merge(job, 1, Integer::sum);
                // Set once merge has returned: a reader may see the counter before its backup has it.
                ctx.map("started").put(job, attempt);
                if (attempt == 1) {
                    Thread.sleep(Duration.ofMinutes(1)); // the first attempt is still running when its node dies
                }
                return "attempt " + attempt + " finished on " + ctx.member();
            });
            LegioMap<String, Integer> attempts = node1.memberMap("attempts");
            LegioMap<String, Integer> started = node1.memberMap("started");
            Await.until("attempt 1 to start", () -> started.get(job) != null);
            out.println("attempt 1 running on node 3; the caller's future is not done: " + !result.isDone());

            out.step("kill -9 node 3 while it runs the task");
            long killed = System.nanoTime();
            node3.kill();
            String done = result.get(Await.TIMEOUT.toSeconds(), TimeUnit.SECONDS);
            out.printf("%s, %d ms after the kill", done, (System.nanoTime() - killed) / 1_000_000);
            Expect.that(done.startsWith("attempt 2 "), "the task ran again after its member died");
            Expect.that(attempts.get(job) == 2, "the task ran twice in all: at least once, not exactly once");
        }
    }
}
