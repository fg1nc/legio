package io.fginc.legio.sim;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;

import io.fginc.legio.LegioConfig;
import io.fginc.legio.Mandatum;
import io.fginc.legio.api.LegioException;
import io.fginc.legio.api.UnknownOutcomeException;
import io.fginc.legio.spi.Address;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.function.UnaryOperator;
import org.junit.jupiter.api.Test;

/**
 * A task's result reaches the process that asked for it, and only that one; the caller never waits
 * without end. Over many seeds ({@link Seeds}).
 */
class SimulatedTaskDeliveryTest {

    /** The running simulation, for the tasks to sleep in virtual time on the node that runs them. */
    private static volatile Simulation sim;

    private static volatile boolean oldTaskStarted;

    private static void pause(String host, long millis) {
        sim.scheduler().group(host).sleep(Duration.ofMillis(millis));
    }

    /**
     * The caller crashes while its task runs elsewhere and comes back at once with the same identity.
     * Its new process submits tasks as soon as it sees the workers. Each gets its own result, never the
     * result of the earlier process's task, and none is dropped when the other members hear of the
     * restart.
     */
    @Test
    void aRestartedCallerGetsItsOwnResults() {
        Seeds.check(RESTART_SETUP, SimulatedTaskDeliveryTest::restartedCaller);
    }

    /** node-1 knows only node-3: node-2 hears of node-1's restart later, by gossip. */
    static final UnaryOperator<Simulation.Builder> RESTART_SETUP =
            b -> b.node("node-1", c -> c.discovery(() -> List.of(new Address("node-3", LegioConfig.DEFAULT_PORT))));

    static void restartedCaller(Simulation s) {
        {
            sim = s;
            List<SimNode> all = List.of(s.start("node-1"), s.start("node-2"), s.start("node-3"));
            s.awaitWorkers(3, all.toArray(SimNode[]::new));
            long oldMillis = 500 + Math.floorMod(s.seed() * 7919, 9_000);
            oldTaskStarted = false;
            Mandatum<String> old = ctx -> {
                oldTaskStarted = true;
                pause("node-2", oldMillis);
                return "OLD";
            };
            all.get(0).executor().submitToMember(all.get(1).member(), old);
            s.await("old task running on node-2", () -> oldTaskStarted, Duration.ofSeconds(5));
            all.get(0).crash();
            s.runFor(Duration.ofMillis(Math.floorMod(s.seed() * 104_729, 3) * 400L));
            SimNode restarted = s.start("node-1");
            // Wait only on the caller: node-2 may still know its previous generation.
            s.awaitWorkers(3, restarted);

            List<CompletableFuture<String>> fresh = new ArrayList<>();
            for (int i = 0; i < 4; i++) {
                int n = i;
                SimNode target = all.get(1 + n % 2);
                String host = target.host();
                Mandatum<String> task = ctx -> {
                    pause(host, 10_000);
                    return "NEW-" + n;
                };
                fresh.add(restarted.executor().submitToMember(target.member(), task));
            }
            s.await(
                    "every new task done",
                    () -> fresh.stream().allMatch(CompletableFuture::isDone),
                    Duration.ofMinutes(1));
            for (int i = 0; i < fresh.size(); i++) {
                assertEquals("NEW-" + i, fresh.get(i).join(), "task " + i);
            }
        }
    }

    /**
     * The link between the caller and the member running its task breaks for 15 s around the end of
     * the task, while both still reach a third member, so neither leaves the other's view. The result
     * arrives once the link is back.
     */
    @Test
    void aResultHeldUpByABrokenLinkArrivesAfterwards() {
        Seeds.check(SimulatedTaskDeliveryTest::brokenLink);
    }

    static void brokenLink(Simulation s) {
        {
            sim = s;
            SimNode a = s.start("node-1");
            SimNode b = s.start("node-2");
            SimNode c = s.start("node-3");
            s.awaitWorkers(3, a, b, c);
            Mandatum<String> task = ctx -> {
                pause("node-2", 1_000);
                return "RESULT";
            };
            CompletableFuture<String> future = a.executor().submitToMember(b.member(), task);
            s.runFor(Duration.ofMillis(500));
            s.network().partition(List.of("node-1"), List.of("node-2"));
            s.runFor(Duration.ofSeconds(15));
            s.network().heal();
            s.await("task done", future::isDone, Duration.ofMinutes(1));
            assertEquals("RESULT", future.join());
        }
    }

    /**
     * The link stays broken while both members stay in each other's view: the caller cannot tell
     * whether the task ran. It ends with an {@link UnknownOutcomeException}, within the operation
     * timeout of losing touch, rather than waiting for ever.
     */
    @Test
    void aCallerThatLosesTouchWithTheTaskEndsWithAnUnknownOutcome() {
        Seeds.check(SimulatedTaskDeliveryTest::lostTouch);
    }

    static void lostTouch(Simulation s) {
        {
            sim = s;
            SimNode a = s.start("node-1");
            SimNode b = s.start("node-2");
            SimNode c = s.start("node-3");
            s.awaitWorkers(3, a, b, c);
            Mandatum<String> task = ctx -> {
                pause("node-2", 1_000);
                return "RESULT";
            };
            CompletableFuture<String> future = a.executor().submitToMember(b.member(), task);
            s.runFor(Duration.ofMillis(500));
            s.network().partition(List.of("node-1"), List.of("node-2"));
            s.await("task ended", future::isDone, Duration.ofMinutes(1));
            Throwable error =
                    assertThrows(CompletionException.class, future::join).getCause();
            assertInstanceOf(LegioException.class, error);
            if (a.members().contains(b.member())) {
                assertInstanceOf(UnknownOutcomeException.class, error, error.toString());
            }
        }
    }

    /**
     * The worker of a group accepts its task, but its answer is lost, and it refuses the connections of
     * the caller from then on. The caller never heard of the acceptance: it still says that the task may
     * have run. A worker that refuses the connections from the start leaves nothing uncertain.
     */
    @Test
    void aGroupTellsALostAcceptanceFromATaskNeverSent() {
        Seeds.check(SimulatedTaskDeliveryTest::lostAcceptance);
    }

    private static volatile int accepted;

    static void lostAcceptance(Simulation s) {
        sim = s;
        accepted = 0;
        SimNode a = s.start("node-1");
        SimNode b = s.start("node-2");
        SimNode c = s.start("node-3");
        s.awaitWorkers(3, a, b, c);
        Mandatum<String> task = ctx -> {
            accepted++;
            pause("node-2", 60_000);
            return "LOST";
        };
        s.network().dropAnswers(answer -> true);
        var lost = a.executor().submitToMembers(List.of(b.member()), task).get(b.member());
        s.await("the task runs", () -> accepted > 0, Duration.ofSeconds(5));
        s.runFor(Duration.ofMillis(20)); // the answer leaves just after the task starts
        s.network().dropAnswers(null);
        s.network().refuse("node-1", "node-2");
        s.await("task ended", lost::isDone, Duration.ofMinutes(1));
        assertInstanceOf(
                UnknownOutcomeException.class,
                assertThrows(CompletionException.class, lost::join).getCause());

        s.network().refuse("node-1", "node-3");
        int before = accepted;
        var refused = a.executor().submitToMembers(List.of(c.member()), task).get(c.member());
        s.await("task ended", refused::isDone, Duration.ofMinutes(1));
        Throwable error = assertThrows(CompletionException.class, refused::join).getCause();
        assertEquals(LegioException.class, error.getClass(), error.toString());
        assertEquals(before, accepted);
    }
}
