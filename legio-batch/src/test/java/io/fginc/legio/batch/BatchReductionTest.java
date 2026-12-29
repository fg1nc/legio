package io.fginc.legio.batch;

import static org.junit.jupiter.api.Assertions.*;

import io.fginc.legio.ClusterExecutor;
import io.fginc.legio.LegioConfig;
import io.fginc.legio.LegioNode;
import io.fginc.legio.TestPorts;
import io.fginc.legio.engine.Compute;
import java.util.ArrayList;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

@Timeout(60)
class BatchReductionTest {
    private static final Batch.Credits CREDITS = new Batch.Credits(6, 1000000, 100000);
    private final String cluster = UUID.randomUUID().toString();
    private final ArrayList<LegioNode> nodes = new ArrayList<>();

    private LegioNode start() throws InterruptedException {
        var config = LegioConfig.builder()
                .service(ClusterExecutor.SERVICE)
                .clusterName(cluster)
                .port(TestPorts.one())
                .portAutoIncrement(false)
                .bindAddress("127.0.0.1")
                .publicAddress("127.0.0.1")
                .multicast(false)
                .persistIdentity(false)
                .banner(false);
        if (!nodes.isEmpty())
            config.seeds("127.0.0.1:" + nodes.getFirst().localMember().port());
        nodes.add(LegioNode.start(config.build()));
        var first = nodes.getFirst();
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(15);
        while (first.serviceDirectory().targets(Compute.WORKER).size() != nodes.size()) {
            if (System.nanoTime() > deadline) fail("workers not advertised");
            Thread.sleep(20);
        }
        return first;
    }

    @AfterEach
    void close() {
        nodes.reversed().forEach(LegioNode::close);
    }

    @Test
    void cancellationPreservesSmallTermsAcrossClusterSizes() throws Exception {
        var batch = new Batch<Double>(30, 3030, i -> switch ((int) (i % 3)) {
            case 0 -> 1e30;
            case 1 -> 0.125;
            default -> -1e30;
        });
        for (int members : new int[] {1, 3, 5}) {
            while (nodes.size() < members) start();
            assertEquals(125.0, BatchReduction.sum(batch, nodes.getFirst(), CREDITS));
        }
    }

    @Test
    void foldsFromNonzeroIndexAndRejectsPartialResults() throws Exception {
        var node = start();
        var values = new Batch<Long>(8, 11, i -> i);
        assertEquals("x8910", BatchReduction.fold(values, node, CREDITS, "x", (a, v) -> a + v));
        var broken = new Batch<Double>(8, 11, i -> {
            if (i == 9) throw new IllegalArgumentException("bad draw");
            return 1.0;
        });
        var error = assertThrows(IllegalStateException.class, () -> BatchReduction.sum(broken, node, CREDITS));
        assertTrue(error.getMessage().contains("index 9"));
    }

    @Test
    void roundsOnlyOnceAndRejectsNonFiniteValues() throws Exception {
        var node = start();
        var small = new Batch<Double>(0, 3, i -> i == 2 ? -0.3 : i == 0 ? 0.1 : 0.2);
        assertEquals(0x1.0p-55, BatchReduction.sum(small, node, CREDITS));
        var overflow = new Batch<Double>(0, 2, i -> Double.MAX_VALUE);
        assertThrows(ArithmeticException.class, () -> BatchReduction.sum(overflow, node, CREDITS));
        var invalid = new Batch<Double>(0, 1, i -> Double.NaN);
        assertThrows(IllegalArgumentException.class, () -> BatchReduction.sum(invalid, node, CREDITS));
    }
}
