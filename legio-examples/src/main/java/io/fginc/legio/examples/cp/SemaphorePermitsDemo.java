package io.fginc.legio.examples.cp;

import io.fginc.legio.CpSemaphore;
import io.fginc.legio.LegioNode;
import io.fginc.legio.examples.Await;
import io.fginc.legio.examples.DemoCluster;
import io.fginc.legio.examples.DemoOutput;
import io.fginc.legio.examples.Demos;
import io.fginc.legio.examples.Expect;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Semaphore;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * A limit shared by a cluster, changed while the work goes on: jobs on three members share the
 * connections of a partner's API, whose number the operator raises, lowers and suspends.
 *
 * <p>Each connection is a permit of one CP semaphore. A job takes one, works, and gives it back.
 * {@code increasePermits} lets the jobs that wait go at once. {@code reducePermits} interrupts nobody:
 * the number of free permits falls below 0, and the connections given back fill the gap before a new
 * job starts. {@code drainPermits} takes what is free, so that nothing new starts until it is given back.
 *
 * <p>What you should see: 2 jobs out of 4 run, then all 4 after the increase; after a reduction by 3,
 * the 4 jobs go on and -3 permits are free; once they end, a single connection is left; during the
 * pause no job starts, and one does afterwards.
 *
 * <p>Run it: {@code ./gradlew demo -Pdemo=cp-semaphore}.
 */
public final class SemaphorePermitsDemo {

    private static final String CONNECTIONS = "partner-api";

    private SemaphorePermitsDemo() {}

    public static void main(String[] args) throws Exception {
        Demos.main("cp-semaphore");
    }

    /** Jobs that hold a connection until {@link #end} lets some of them finish. */
    private record Jobs(ExecutorService threads, AtomicInteger running, Semaphore ends) implements AutoCloseable {

        void start(LegioNode node) {
            CpSemaphore connections = node.cp().semaphore(CONNECTIONS);
            threads.execute(() -> {
                connections.acquire();
                try {
                    running.incrementAndGet();
                    ends.acquireUninterruptibly();
                    running.decrementAndGet();
                } finally {
                    connections.release();
                }
            });
        }

        void end(int jobs) {
            ends.release(jobs);
        }

        void awaitRunning(int jobs) {
            Await.until(jobs + " running jobs", () -> running.get() == jobs);
        }

        /** Lets every job left finish, even when the demo fails halfway. */
        @Override
        public void close() {
            ends.release(1_000);
        }
    }

    public static void run(DemoOutput out) throws Exception {
        try (ExecutorService threads = Executors.newVirtualThreadPerTaskExecutor();
                Jobs jobs = new Jobs(threads, new AtomicInteger(), new Semaphore(0));
                DemoCluster cluster = DemoCluster.withSlots(3)) {
            List<LegioNode> nodes = List.of(
                    cluster.start(0, c -> c.cpMemberCount(3)),
                    cluster.start(1, c -> c.cpMemberCount(3)),
                    cluster.start(2, c -> c.cpMemberCount(3)));
            cluster.awaitMembers(3, nodes.toArray(LegioNode[]::new));
            CpSemaphore connections = nodes.getFirst().cp().semaphore(CONNECTIONS);

            out.step("2 connections, 4 jobs on 3 members");
            connections.init(2);
            for (int job = 0; job < 4; job++) {
                jobs.start(nodes.get(job % nodes.size()));
            }
            jobs.awaitRunning(2);
            out.printf("running: %d, free connections: %d", jobs.running().get(), connections.availablePermits());
            Expect.that(connections.availablePermits() == 0, "the two connections are taken");

            out.step("the partner allows 2 more connections");
            connections.increasePermits(2);
            jobs.awaitRunning(4);
            out.printf("running: %d, free connections: %d", jobs.running().get(), connections.availablePermits());

            out.step("the partner takes 3 connections back while the 4 jobs run");
            connections.reducePermits(3);
            int free = connections.availablePermits();
            out.printf("running: %d, free connections: %d", jobs.running().get(), free);
            Expect.that(jobs.running().get() == 4, "a reduction interrupts nobody");
            Expect.that(free == -3, "the reduction is a gap to fill");

            out.step("the 4 jobs end");
            jobs.end(4);
            Await.until("one free connection", () -> connections.availablePermits() == 1);
            out.printf("running: %d, free connections: %d", jobs.running().get(), connections.availablePermits());

            out.step("pause: drain what is free, then try to start a job");
            int drained = connections.drainPermits();
            boolean started = connections.tryAcquire(Duration.ofMillis(300));
            out.printf("drained: %d, a job could start: %s", drained, started);
            Expect.that(drained == 1 && !started, "nothing starts during the pause");
            connections.release(drained);
            jobs.start(nodes.getLast());
            jobs.awaitRunning(1);
            out.printf("the pause ends, running: %d", jobs.running().get());
            jobs.end(1);
            Await.until("the last connection given back", () -> connections.availablePermits() == 1);
        }
    }
}
