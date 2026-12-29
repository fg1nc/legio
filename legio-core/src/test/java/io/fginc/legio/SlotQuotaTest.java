package io.fginc.legio;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

import io.fginc.legio.compute.ComputeAccess;
import io.fginc.legio.compute.protocol.ComputeScheduling;
import io.fginc.legio.compute.protocol.ComputeScheduling.Limit;
import io.fginc.legio.compute.protocol.SubmissionQueue;
import io.fginc.legio.dataset.api.Datasets;
import io.fginc.legio.engine.Compute;
import java.io.Serializable;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/**
 * Who the slots count for when a task sends others. One member submits, the other runs everything and
 * gives the submitter a single slot of its four. Both live in this JVM and tasks report to the registry.
 */
@Timeout(60)
class SlotQuotaTest {
    private static final Map<String, Registry> RUNS = new ConcurrentHashMap<>();

    private static final class Registry {
        final AtomicInteger now = new AtomicInteger();
        final AtomicInteger most = new AtomicInteger();
        final Set<String> payers = ConcurrentHashMap.newKeySet();
        Compute worker;
    }

    interface Remote extends Callable<Integer>, Serializable {}

    private final String run = UUID.randomUUID().toString();
    private final Registry registry = new Registry();
    private LegioNode caller;
    private LegioNode worker;

    @BeforeEach
    void start() throws InterruptedException {
        int[] ports = TestPorts.free(2);
        String cluster = "quota-" + UUID.randomUUID();
        caller = LegioNode.start(config(cluster, ports[0]).liteMember(true).build());
        var policy = new ComputeScheduling(
                Map.of(caller.localMember().uuid(), "simulation"), Map.of("simulation", new Limit(0, 1)), 1);
        worker = LegioNode.start(config(cluster, ports[1])
                .seeds("127.0.0.1:" + ports[0])
                .option(ComputeScheduling.POLICY, policy)
                .build());
        await(
                "both members",
                () -> caller.serviceDirectory().targets(Compute.WORKER).size() == 2
                        && worker.serviceDirectory().targets(Compute.WORKER).size() == 2);
        registry.worker = MemberContext.of(worker).engine(Compute.class);
        RUNS.put(run, registry);
    }

    @AfterEach
    void stop() {
        RUNS.remove(run);
        for (var node : new LegioNode[] {caller, worker})
            if (node != null) node.node().crash();
    }

    private static LegioConfig.Builder config(String cluster, int port) {
        return LegioConfig.builder()
                .service(ClusterExecutor.SERVICE)
                .service(Datasets.SERVICE)
                .clusterName(cluster)
                .port(port)
                .portAutoIncrement(false)
                .bindAddress("127.0.0.1")
                .publicAddress("127.0.0.1")
                .multicast(false)
                .persistIdentity(false)
                .banner(false)
                .taskConcurrency(4);
    }

    /** Counts the tasks that run at once on the worker. */
    private static int leaf(String run) {
        var registry = RUNS.get(run);
        String payer = ComputeAccess.payerOfRunningTask(registry.worker);
        if (payer == null) return 0; // on the other member
        registry.payers.add(payer);
        registry.most.accumulateAndGet(registry.now.incrementAndGet(), Math::max);
        try {
            Thread.sleep(30);
        } catch (InterruptedException stopped) {
            Thread.currentThread().interrupt();
        }
        registry.now.decrementAndGet();
        return 1;
    }

    private void assertOneAtOnceForTheCaller() {
        assertEquals(Set.of(caller.localMember().uuid()), registry.payers);
        assertEquals(1, registry.most.get());
    }

    @Test
    void subTasksCountForTheMemberThatSentTheFirstTask() throws Exception {
        String id = run;
        int done = caller.executor()
                .submitToMember(worker.localMember(), task -> {
                    var futures = new ArrayList<CompletableFuture<Integer>>();
                    for (int i = 0; i < 6; i++) {
                        futures.add(task.legio().executor().submitToMember(task.member(), sub -> leaf(id)));
                    }
                    int sum = futures.get(0).get() + futures.get(1).get(20, TimeUnit.SECONDS);
                    for (var future : futures.subList(2, 6))
                        sum += future.thenApply(n -> n).join();
                    // The task has its slot again, and pays with it.
                    return sum + leaf(id);
                })
                .get(30, TimeUnit.SECONDS);
        assertEquals(7, done);
        assertOneAtOnceForTheCaller();
    }

    @Test
    void severalTasksThatWaitForTheirSubTasksAllFinish() throws Exception {
        String id = run;
        var parents = new ArrayList<CompletableFuture<Integer>>();
        for (int i = 0; i < 5; i++) {
            parents.add(caller.executor()
                    .submitToMember(
                            worker.localMember(),
                            task -> task.legio()
                                    .executor()
                                    .submitToMember(task.member(), sub -> leaf(id))
                                    .get()));
        }
        for (var parent : parents) assertEquals(1, parent.get(30, TimeUnit.SECONDS));
        assertOneAtOnceForTheCaller();
    }

    @Test
    void tasksSentThroughAnExecutorServiceCountForTheSameMember() throws Exception {
        String id = run;
        caller.executor()
                .submitToMember(worker.localMember(), task -> {
                    try (var service = task.legio().executorService()) {
                        Remote leaf = () -> leaf(id);
                        service.submit(leaf).get();
                        service.submit(leaf).get(20, TimeUnit.SECONDS);
                        for (var future : service.invokeAll(List.of(leaf, leaf, leaf, leaf))) future.get();
                        service.invokeAny(List.of(leaf, leaf));
                        service.submit(leaf); // closing the service waits for it
                    }
                    return null;
                })
                .get(30, TimeUnit.SECONDS);
        assertOneAtOnceForTheCaller();
    }

    @Test
    void tasksSentThroughASubmissionQueueCountForTheSameMember() throws Exception {
        String id = run;
        caller.executor()
                .submitToMember(worker.localMember(), task -> {
                    int sum = 0;
                    // The queue sends to any member: those that land on the caller count for nothing here.
                    try (var queue = new SubmissionQueue(task.legio().executor(), 100, 1000, Duration.ofSeconds(1))) {
                        var futures = new ArrayList<CompletableFuture<Integer>>();
                        for (int i = 0; i < 6; i++) futures.add(queue.submit(sub -> leaf(id), 0, Duration.ZERO));
                        for (var future : futures) sum += future.get(20, TimeUnit.SECONDS);
                    }
                    return sum + leaf(id);
                })
                .get(30, TimeUnit.SECONDS);
        assertOneAtOnceForTheCaller();
    }

    @Test
    void anAggregationSentByATaskCountsForTheSameMember() throws Exception {
        String id = run;
        for (int i = 0; i < 100; i++)
            worker.<Integer, Integer>memberMap("numbers").set(i, i);
        int partitions = caller.executor()
                .submitToMember(
                        worker.localMember(),
                        task -> task.legio()
                                .executor()
                                .<Integer, Integer, Integer>aggregate("numbers", entries -> leaf(id), Integer::sum)
                                .get())
                .get(50, TimeUnit.SECONDS);
        assertTrue(partitions > 0);
        assertOneAtOnceForTheCaller();
    }

    @Test
    void aDatasetCountsForTheMemberBehindTheTaskThatRunsIt() throws Exception {
        String id = run;
        caller.executor()
                .submitToMember(
                        worker.localMember(),
                        task -> Datasets.on(task.legio())
                                .range(0, 8, 8)
                                .map(n -> leaf(id))
                                .count())
                .get(30, TimeUnit.SECONDS);
        assertOneAtOnceForTheCaller();
    }

    @Test
    void aDetachedJobCountsForTheMemberThatSubmittedIt() throws Exception {
        String id = run;
        for (int i = 0; i < 4; i++) {
            caller.jobs().submitDetached("job-" + i, JobDefinition.of(task -> leaf(id)));
        }
        for (int i = 0; i < 4; i++) {
            String job = "job-" + i;
            await(job, () -> caller.jobs().status(job).state().terminal());
            assertEquals(1, caller.jobs().result(job));
        }
        assertOneAtOnceForTheCaller();
    }

    private static void await(String what, BooleanSupplier condition) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
        while (!condition.getAsBoolean()) {
            if (System.nanoTime() > deadline) fail("Timed out waiting for " + what);
            Thread.sleep(20);
        }
    }
}
