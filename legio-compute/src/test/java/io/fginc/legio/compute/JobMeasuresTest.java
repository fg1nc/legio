package io.fginc.legio.compute;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.ClusterExecutor;
import io.fginc.legio.LegioConfig;
import io.fginc.legio.LegioNode;
import io.fginc.legio.TestPorts;
import io.fginc.legio.api.Schedule;
import io.fginc.legio.metrics.NodeMetrics;
import java.time.Duration;
import org.junit.jupiter.api.Test;

class JobMeasuresTest {
    @Test
    void theMetricsCountTheRegistrationsAndThoseThatAreOver() throws InterruptedException {
        try (var node =
                LegioNode.start(config("jobs").service(ClusterExecutor.SERVICE).build())) {
            var metrics = new NodeMetrics(node);
            awaitSize(metrics, 0, 0);
            for (int i = 0; i < 3; i++) assertTrue(node.jobs().submit("done-" + i, ctx -> "done"));
            node.jobs().schedule("later", Schedule.after(Duration.ofHours(1)), ctx -> "later");
            awaitSize(metrics, 4, 3);
            node.jobs().cancel("later");
            awaitSize(metrics, 4, 4);
            node.jobs().remove("done-0");
            awaitSize(metrics, 3, 3);
        }
    }

    @Test
    void aMemberWithoutTheServiceReportsNothing() {
        try (var node = LegioNode.start(config("no-jobs").build())) {
            assertFalse(new NodeMetrics(node).prometheus().contains("legio_jobs_"));
        }
    }

    private static void awaitSize(NodeMetrics metrics, int registered, int finished) throws InterruptedException {
        String expected = "legio_jobs_registered " + registered + "\n";
        String over = "legio_jobs_finished " + finished + "\n";
        long deadline = System.nanoTime() + Duration.ofSeconds(30).toNanos();
        for (String text = metrics.prometheus();
                !text.contains(expected) || !text.contains(over);
                text = metrics.prometheus()) {
            assertTrue(System.nanoTime() < deadline, text);
            Thread.sleep(20);
        }
    }

    private static LegioConfig.Builder config(String cluster) {
        int port = TestPorts.one();
        return LegioConfig.builder()
                .clusterName(cluster + "-" + port)
                .bindAddress("127.0.0.1")
                .port(port)
                .portAutoIncrement(false)
                .multicast(false)
                .persistIdentity(false)
                .banner(false);
    }
}
