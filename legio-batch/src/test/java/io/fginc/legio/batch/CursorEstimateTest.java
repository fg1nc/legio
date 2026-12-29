package io.fginc.legio.batch;

import static org.junit.jupiter.api.Assertions.*;

import io.fginc.legio.ClusterExecutor;
import io.fginc.legio.LegioConfig;
import io.fginc.legio.LegioNode;
import io.fginc.legio.Member;
import io.fginc.legio.MemberContext;
import io.fginc.legio.TestPorts;
import io.fginc.legio.engine.Compute;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestReporter;
import org.junit.jupiter.api.Timeout;

/// One worker at a constant cost per index, a reader that never pauses. The remaining reading
/// time is then known exactly: compare it with estimatedRemaining() after each page.
///
/// Tolerance: within a factor 1.5 either way. The estimate counts what the reader has received,
/// while the window already holds computed packets; that lead makes it up to about 15 % high
/// after a tenth of the batch, and less later. The clock is virtual, so machine load does not
/// widen the spread.
@Timeout(120)
class CursorEstimateTest {
    private static LegioNode node;

    @BeforeAll
    static void start() {
        node = LegioNode.start(LegioConfig.builder()
                .service(ClusterExecutor.SERVICE)
                .clusterName(UUID.randomUUID().toString())
                .taskConcurrency(1)
                .port(TestPorts.one())
                .portAutoIncrement(false)
                .bindAddress("127.0.0.1")
                .publicAddress("127.0.0.1")
                .multicast(false)
                .persistIdentity(false)
                .banner(false)
                .build());
    }

    @AfterAll
    static void stop() {
        node.close();
    }

    /// Virtual time: a packet costs `perIndex` per index, reading the clock costs 50 ns.
    private static final class Steady implements Compute {
        final long perIndex;
        long now;

        Steady(long perIndex) {
            this.perIndex = perIndex;
        }

        long clock() {
            return now += 50;
        }

        @Override
        public CompletableFuture<byte[]> submit(Member member, byte[] task, Context context) {
            try {
                var local = MemberContext.of(node);
                byte[] bytes = ((MemberContext.BinaryTask) local.decodeTask(task)).call(node);
                now += ((List<?>) local.serializer().fromBytes(bytes)).size() * perIndex;
                return CompletableFuture.completedFuture(bytes);
            } catch (Exception e) {
                throw new AssertionError(e);
            }
        }

        @Override
        public <R> R await(CompletableFuture<R> future) throws InterruptedException, ExecutionException {
            return future.get();
        }

        @Override
        public <R> CompletableFuture<R> local(Callable<R> task) {
            throw new AssertionError();
        }
    }

    private record Spread(double lowest, double highest) {}

    /// Ratio of the estimate to the real remaining time, over the pages of the middle of the run.
    private static Spread spread(int pageSize, long perIndexNanos, long indices) throws Exception {
        var engine = new Steady(perIndexNanos);
        var worker = new Member("w", "127.0.0.1", 6001, false);
        var run = new AdaptiveRun<Long>(
                engine,
                MemberContext.of(node),
                engine::clock,
                List.of(worker),
                member -> CompletableFuture.completedFuture(true));
        var batch = new Batch<Long>(0, indices, i -> i);
        // the credits of the README example
        var credits = new Batch.Credits(4, 3L * 1024 * 1024, 512 * 1024);
        var at = new ArrayList<Long>();
        var estimates = new ArrayList<Long>();
        try (var cursor = new BatchCursor<>(batch, credits, pageSize, run)) {
            for (var page = cursor.nextPage(); !page.isEmpty(); page = cursor.nextPage()) {
                at.add(engine.now);
                estimates.add(cursor.estimatedRemaining().orElseThrow().toNanos());
            }
        }
        long end = engine.now;
        double lowest = Double.MAX_VALUE;
        double highest = 0;
        // skip the first tenth (packets still growing) and the last tenth (little left)
        for (int i = at.size() / 10; i < at.size() * 9 / 10; i++) {
            double ratio = estimates.get(i) / (double) (end - at.get(i));
            lowest = Math.min(lowest, ratio);
            highest = Math.max(highest, ratio);
        }
        return new Spread(lowest, highest);
    }

    @Test
    void estimateStaysCloseToTheRealRemainingTimeWhateverThePageSize(TestReporter reporter) throws Exception {
        var report = new StringBuilder();
        boolean wrong = false;
        for (long perIndex : new long[] {10_000, 1_000_000}) {
            for (int pageSize : new int[] {1, 10, 100, 1000, 10_000}) {
                long indices = perIndex == 10_000 ? 400_000 : 20_000;
                var spread = spread(pageSize, perIndex, indices);
                report.append(String.format(
                        Locale.ROOT,
                        "%n%d µs per index, pages of %d: estimate / real from %.2e to %.2e",
                        perIndex / 1000,
                        pageSize,
                        spread.lowest,
                        spread.highest));
                wrong |= spread.lowest < 1 / 1.5 || spread.highest > 1.5;
            }
        }
        reporter.publishEntry("estimate ratios", report.toString());
        assertFalse(wrong, "estimatedRemaining() is off by more than a factor 1.5:" + report);
    }
}
