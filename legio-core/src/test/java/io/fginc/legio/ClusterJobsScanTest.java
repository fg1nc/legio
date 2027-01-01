package io.fginc.legio;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.compute.ComputeAccess;
import java.time.Duration;
import java.util.UUID;
import java.util.function.BooleanSupplier;
import org.junit.jupiter.api.Test;

/** The scan that places registered work reads only what can still be placed, not every finished job. */
class ClusterJobsScanTest {

    private static final int FINISHED = 500;

    @Test
    void finishedJobsAreNotReadAgainAtEveryScan() throws Exception {
        int port = TestPorts.one();
        try (LegioNode legio = LegioNode.start(LegioConfig.builder()
                .service(io.fginc.legio.ClusterExecutor.SERVICE)
                .clusterName("jobs-scan-" + UUID.randomUUID())
                .bindAddress("127.0.0.1")
                .publicAddress("127.0.0.1")
                .persistIdentity(false)
                .port(port)
                .portAutoIncrement(false)
                .multicast(false)
                .banner(false)
                .build())) {
            await("ready", legio::isReady);
            ClusterJobs jobs = legio.jobs();
            for (int i = 0; i < FINISHED; i++) {
                assertTrue(jobs.submit("job-" + i, ctx -> "done"));
            }
            await("every job done", () -> {
                for (int i = 0; i < FINISHED; i++) {
                    if (jobs.status("job-" + i).state() != ClusterJobs.State.SUCCEEDED) {
                        return false;
                    }
                }
                return true;
            });

            long before = ComputeAccess.entriesRead(jobs);
            Thread.sleep(2_000);
            long read = ComputeAccess.entriesRead(jobs) - before;
            // Ten scans: at most one of them is the full pass, which lists and reads every entry.
            assertTrue(
                    read <= 2 * FINISHED + 10,
                    read + " entries listed or read by the scans of 2 s, with " + FINISHED + " finished jobs");

            // A job registered now, or again under the name of a removed one, still runs.
            assertTrue(jobs.submit("late", ctx -> "late"));
            await("late job done", () -> jobs.status("late").state() == ClusterJobs.State.SUCCEEDED);
            assertTrue(jobs.remove("job-0"));
            assertTrue(jobs.submit("job-0", ctx -> "again"));
            await("job submitted again done", () -> jobs.status("job-0").state() == ClusterJobs.State.SUCCEEDED);
            assertEquals("again", jobs.result("job-0"));
        }
    }

    private static void await(String what, BooleanSupplier condition) throws InterruptedException {
        long deadline = System.nanoTime() + Duration.ofSeconds(30).toNanos();
        while (!condition.getAsBoolean()) {
            if (System.nanoTime() > deadline) {
                throw new AssertionError("Timed out waiting for " + what);
            }
            Thread.sleep(20);
        }
    }
}
