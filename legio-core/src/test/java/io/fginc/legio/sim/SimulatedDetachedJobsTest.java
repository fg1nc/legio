package io.fginc.legio.sim;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.ClusterJobs.State;
import io.fginc.legio.JobDefinition;
import io.fginc.legio.JobReceipt;
import io.fginc.legio.JobRefusedException;
import io.fginc.legio.api.UnknownOutcomeException;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;

/** What the receipt of a detached job promises, on simulated nodes, over many seeds ({@link Seeds}). */
class SimulatedDetachedJobsTest {

    private static final Duration LIMIT = Duration.ofMinutes(2);

    /** Runs of the last step, per seed. */
    private static final Map<Long, AtomicInteger> RUNS = new ConcurrentHashMap<>();

    @Test
    void anAcceptedJobSurvivesASubmitterThatDiesOnItsReceipt() {
        Seeds.check(sim -> {
            SimNode a = sim.start();
            SimNode b = sim.start();
            SimNode c = sim.start();
            sim.awaitMembers(3, a, b, c);
            JobDefinition definition = definition(sim.seed(), b);
            AtomicReference<JobReceipt> receipt = new AtomicReference<>();
            a.run("submit", () -> {
                receipt.set(a.jobs().submitDetached("closing", definition));
                a.crash();
            });
            sim.await("receipt", () -> receipt.get() != null, LIMIT);
            sim.awaitMembers(2, b, c);
            sim.await("finished", () -> b.jobs().status("closing").state() == State.SUCCEEDED, LIMIT);
            assertEquals(42, b.jobs().result("closing"));
        });
    }

    @Test
    void sendingTheRequestAgainAfterALostReceiptFindsOneJob() {
        Seeds.check(sim -> {
            SimNode a = sim.start();
            SimNode b = sim.start();
            SimNode c = sim.start();
            SimNode d = sim.start();
            sim.awaitMembers(4, a, b, c, d);
            JobDefinition definition = definition(sim.seed(), b);
            // An identifier another member holds, which dies around the time the request reaches it.
            String id = null;
            for (int i = 0; id == null; i++) {
                int p = a.node().partitions().partitionOf(a.node().serializer().toBytes("closing-" + i));
                if (a.node().partitions().table().primary(p).equals(d.member())) id = "closing-" + i;
            }
            String job = id;
            AtomicInteger created = new AtomicInteger();
            AtomicReference<JobReceipt> receipt = new AtomicReference<>();
            a.run("submit", () -> {
                while (receipt.get() == null) {
                    try {
                        JobReceipt given = a.jobs().submitDetached(job, definition);
                        if (given.created()) created.incrementAndGet();
                        receipt.set(given);
                    } catch (UnknownOutcomeException lost) {
                        // the contract: send the same request again
                    } catch (JobRefusedException refused) {
                        assertEquals(JobRefusedException.Reason.UNAVAILABLE, refused.reason());
                    }
                }
            });
            // Up to 30 ms: before the request arrives, before it is copied, copied but not answered, answered.
            sim.runFor(Duration.ofNanos(Math.floorMod(sim.seed() * 7_919_317, 30_000_000)));
            d.crash();
            sim.await("receipt", () -> receipt.get() != null, LIMIT);
            sim.awaitMembers(3, a, b, c);
            JobReceipt again = a.jobs().submitDetached(job, definition);
            assertEquals(
                    new JobReceipt(
                            job, receipt.get().definition(), receipt.get().acceptedAt(), false),
                    again);
            assertTrue(created.get() <= 1);
            sim.await("finished", () -> b.jobs().status(job).state() == State.SUCCEEDED, LIMIT);
            assertEquals(42, b.jobs().result(job));
        });
    }

    @Test
    void cancellationAndCompletionHaveOneWinner() {
        Seeds.check(sim -> {
            SimNode a = sim.start();
            SimNode b = sim.start();
            SimNode c = sim.start();
            sim.awaitMembers(3, a, b, c);
            JobDefinition definition =
                    definition(sim.seed(), c).controlledBy(b.member().uuid());
            a.jobs().submitDetached("closing", definition);
            sim.runFor(Duration.ofMillis(Math.floorMod(sim.seed() * 7919, 1500)));
            boolean cancelled = b.jobs().cancel("closing");
            sim.await("decided", () -> c.jobs().status("closing").state() != State.RUNNING, LIMIT);
            State expected = cancelled ? State.CANCELLED : State.SUCCEEDED;
            sim.runFor(Duration.ofSeconds(5));
            for (SimNode node : List.of(a, b, c)) {
                assertEquals(expected, node.jobs().status("closing").state());
            }
            assertTrue(RUNS.getOrDefault(sim.seed(), new AtomicInteger()).get() <= 1);
        });
    }

    private static JobDefinition definition(long seed, SimNode reader) {
        RUNS.remove(seed);
        return JobDefinition.of(ctx -> 40, (ctx, n) -> {
                    RUNS.computeIfAbsent(seed, s -> new AtomicInteger()).incrementAndGet();
                    return (int) n + 2;
                })
                .readableBy(reader.member().uuid());
    }
}
