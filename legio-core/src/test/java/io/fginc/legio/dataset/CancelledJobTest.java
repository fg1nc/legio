package io.fginc.legio.dataset;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.LegioConfig;
import io.fginc.legio.LegioNode;
import io.fginc.legio.MemberContext;
import io.fginc.legio.TestPorts;
import io.fginc.legio.dataset.api.DatasetEngine;
import io.fginc.legio.dataset.api.Datasets;
import java.time.Duration;
import java.util.UUID;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;

/** A job whose submitter gave up, on one member that looks for jobs to take over at that very moment. */
class CancelledJobTest {

    private static final AtomicInteger RUNS = new AtomicInteger();
    private static final Semaphore STARTED = new Semaphore(0);

    @Test
    void aCancelledJobDoesNotStartAgain() throws Exception {
        int jobs = 200;
        try (var node = LegioNode.start(LegioConfig.builder()
                .service(Datasets.SERVICE)
                .clusterName("cancelled-job-" + UUID.randomUUID())
                .port(TestPorts.free(1)[0])
                .publicAddress("127.0.0.1")
                .persistIdentity(false)
                .multicast(false)
                .banner(false)
                .build())) {
            var service = (DatasetService) MemberContext.of(node).engine(DatasetEngine.class);
            for (int i = 0; i < jobs; i++) {
                var job = Datasets.on(node).range(0, 1, 1).map(n -> block()).countTracked();
                assertTrue(STARTED.tryAcquire(10, TimeUnit.SECONDS), "job " + i + " did not start");
                job.result().cancel(true);
                // Once nothing coordinates it, it must not read as running: the next look would start it again.
                if (!service.busy()) assertEquals(0, running(service), "job " + i + " reads as running");
                service.scanJobs();
            }
            long deadline = System.nanoTime() + Duration.ofSeconds(10).toNanos();
            while (service.busy() && System.nanoTime() < deadline) Thread.sleep(10);
            assertFalse(service.busy(), "A job still has a coordinator");
            assertEquals(jobs, RUNS.get(), "runs of " + jobs + " jobs");
        }
    }

    private static long running(DatasetService service) {
        return service.jobs().stream()
                .filter(job -> job.status().equals("RUNNING"))
                .count();
    }

    private static int block() {
        RUNS.incrementAndGet();
        STARTED.release();
        try {
            Thread.sleep(Duration.ofMinutes(1));
        } catch (InterruptedException cancelled) {
            Thread.currentThread().interrupt();
        }
        return 0;
    }
}
