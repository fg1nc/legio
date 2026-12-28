package io.fginc.legio.batch;

import static org.junit.jupiter.api.Assertions.*;

import io.fginc.legio.ClusterExecutor;
import io.fginc.legio.ClusterJobs;
import io.fginc.legio.JobDefinition;
import io.fginc.legio.JobRefusedException;
import io.fginc.legio.LegioConfig;
import io.fginc.legio.LegioNode;
import io.fginc.legio.TestPorts;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

@Timeout(60)
class DetachedBatchTest {
    private static final Batch.Credits CREDITS = new Batch.Credits(2, 1000000, 100000);
    private static final CountDownLatch STARTED = new CountDownLatch(1);
    private static final CountDownLatch RELEASE = new CountDownLatch(1);

    private record Scale(long factor) implements Batch.Function<Long> {
        @Override
        public Long apply(long index) throws InterruptedException {
            STARTED.countDown();
            RELEASE.await();
            if (index == 5) throw new IllegalArgumentException("five");
            return index * factor;
        }
    }

    private static LegioConfig.Builder config(String cluster, String name) {
        return LegioConfig.builder()
                .service(ClusterExecutor.SERVICE)
                .clusterName(cluster)
                .nodeId(name)
                .taskConcurrency(1)
                .port(TestPorts.one())
                .portAutoIncrement(false)
                .bindAddress("127.0.0.1")
                .publicAddress("127.0.0.1")
                .multicast(false)
                .persistIdentity(false)
                .banner(false);
    }

    private static JobDefinition definition(long factor) {
        return new Batch<>(4, 24, new Scale(factor)).detached(CREDITS, "rows");
    }

    private static void conflict(ClusterJobs jobs, JobDefinition other) {
        var refusal = assertThrows(JobRefusedException.class, () -> jobs.submitDetached("run", other));
        assertEquals(JobRefusedException.Reason.CONFLICT, refusal.reason());
    }

    @Test
    void retriesDuringExecutionAndFinishesWithOnlyTheCoordinatorsSlot() throws Exception {
        String cluster = UUID.randomUUID().toString();
        try (var worker = LegioNode.start(config(cluster, "worker").build())) {
            try (var client = LegioNode.start(config(cluster, "client")
                    .liteMember(true)
                    .computeWorker(false)
                    .seeds("127.0.0.1:" + worker.localMember().port())
                    .build())) {
                while (!client.isReady()
                        || !worker.isReady()
                        || client.members().size() != 2) {
                    Thread.sleep(20);
                }
                var jobs = client.jobs();
                var first = jobs.submitDetached("run", definition(2).readableBy("worker", "reader"));
                assertTrue(first.created());
                assertTrue(STARTED.await(15, TimeUnit.SECONDS));
                var retry = jobs.submitDetached("run", definition(2).readableBy("reader", "worker"));
                assertFalse(retry.created());
                assertEquals(first.definition(), retry.definition());
                assertEquals(first.acceptedAt(), retry.acceptedAt());
                conflict(jobs, definition(3).readableBy("worker", "reader"));
                conflict(jobs, definition(2).readableBy("worker"));
                conflict(jobs, definition(2).readableBy("worker", "reader").controlledBy("reader"));
            } finally {
                RELEASE.countDown();
            }

            var jobs = worker.jobs();
            while (!jobs.status("run").state().terminal()) {
                Thread.sleep(20);
            }
            assertEquals(ClusterJobs.State.SUCCEEDED, jobs.status("run").state());
            assertEquals(new ClusterJobs.MapOutput("rows", 20), jobs.result("run"));
            var rows = worker.<Long, Batch.Result<Long>>memberMap("rows");
            assertEquals(new Batch.Value<>(4, 8L), rows.get(4L));
            assertInstanceOf(Batch.Failure.class, rows.get(5L));
            assertEquals(new Batch.Value<>(23, 46L), rows.get(23L));
        }
    }
}
