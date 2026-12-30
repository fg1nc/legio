package io.fginc.legio.sim;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.api.CounterSession;
import io.fginc.legio.api.StaleReplicaException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;

/**
 * A counter session that moves between the members, as the one of an HTTP client does: whatever the network
 * loses, it never goes back and always sees its own changes, or says that it cannot.
 */
class CounterSessionSimulationTest {
    private static final Duration CONVERGE = Duration.ofSeconds(30);

    /** The copy of the member the session is connected to. */
    private static final class Moving implements CounterSession.Copy {
        SimNode node;

        @Override
        public CounterSession.Reading read(String observation) {
            return node.counter("sales").read(observation);
        }

        @Override
        public CounterSession.Reading add(long delta, String observation) {
            return node.counter("sales").add(delta, observation);
        }
    }

    @Test
    void aSessionThatMovesNeverGoesBackAndRefusedChangesAreNotCounted() {
        var refused = new AtomicInteger();
        var moves = new AtomicInteger();
        Seeds.check(b -> b.lossRate(0.2).clockSkew(Duration.ofSeconds(2)), sim -> {
            Random random = new Random(sim.seed());
            List<SimNode> nodes = List.of(sim.start(), sim.start(), sim.start());
            sim.awaitMembers(3, nodes.toArray(SimNode[]::new));
            var where = new Moving();
            var session = CounterSession.on(where);
            long expected = 0;
            // Every change adds, so a total that shrinks has lost one.
            long seen = 0;
            for (int i = 0; i < 80; i++) {
                if (i % 20 == 5) {
                    var cut = nodes.get(random.nextInt(nodes.size()));
                    var others = nodes.stream()
                            .filter(n -> n != cut)
                            .map(SimNode::host)
                            .toList();
                    sim.network().partition(List.of(cut.host()), others);
                }
                if (i % 20 == 15) sim.network().heal();
                int elsewhere = random.nextInt(1, 100);
                nodes.get(random.nextInt(nodes.size())).counter("sales").addAndGet(elsewhere);
                expected += elsewhere;
                SimNode next = nodes.get(random.nextInt(nodes.size()));
                if (next != where.node) moves.incrementAndGet();
                where.node = next;
                long before = next.counter("sales").get();
                try {
                    if (random.nextBoolean()) {
                        long total = session.get();
                        assertTrue(total >= seen, total + " after " + seen);
                        seen = total;
                    } else {
                        int mine = random.nextInt(1, 100);
                        long previous = session.getAndAdd(mine);
                        expected += mine;
                        assertTrue(previous >= seen, previous + " after " + seen);
                        seen = previous + mine;
                    }
                } catch (StaleReplicaException late) {
                    refused.incrementAndGet();
                    assertEquals("sales", late.counter());
                    assertEquals(before, next.counter("sales").get());
                }
                sim.runFor(Duration.ofMillis(random.nextInt(50)));
            }
            sim.network().heal();
            long total = expected;
            sim.await(
                    "every member sees " + total,
                    () -> nodes.stream().allMatch(n -> n.counter("sales").get() == total),
                    CONVERGE);
            for (SimNode node : nodes) {
                where.node = node;
                assertEquals(total, session.get());
            }
        });
        // A single replayed seed may meet no late copy.
        if (Seeds.count() > 1)
            assertTrue(moves.get() > 0 && refused.get() > 0, refused + " refusals in " + moves + " moves");
    }

    @Test
    void aSessionSaysWhenItsChangesAreGoneAndRestartsWithoutChangingTheTotal() {
        Seeds.check(sim -> {
            List<SimNode> nodes = new ArrayList<>(List.of(sim.start(), sim.start(), sim.start()));
            sim.awaitMembers(3, nodes.toArray(SimNode[]::new));
            SimNode author = nodes.getFirst();
            List<SimNode> others = nodes.subList(1, 3);
            var where = new Moving();
            where.node = author;
            var session = CounterSession.on(where);
            assertEquals(5, session.addAndGet(5));
            sim.await(
                    "the first change is everywhere",
                    () -> others.stream().allMatch(n -> n.counter("sales").get() == 5),
                    CONVERGE);
            sim.network()
                    .partition(
                            List.of(author.host()),
                            others.stream().map(SimNode::host).toList());
            assertEquals(12, session.addAndGet(7));
            // The network drops what is in flight when it should arrive.
            sim.runFor(Duration.ofMillis(100));
            author.crash();
            sim.network().heal();
            sim.runFor(Duration.ofSeconds(30));
            for (SimNode node : others) {
                where.node = node;
                assertThrows(StaleReplicaException.class, session::get);
                assertThrows(StaleReplicaException.class, session::incrementAndGet);
                assertEquals(5, node.counter("sales").get());
            }
            session.restart();
            assertEquals(5, session.get());
            assertEquals(5, session.getAndIncrement());
            assertEquals(6, session.get());
        });
    }

    @Test
    void aSessionWaitsForTheChangesThatTheNetworkHolds() {
        Seeds.check(sim -> {
            SimNode a = sim.start();
            SimNode b = sim.start();
            sim.awaitMembers(2, a, b);
            sim.network().partition(List.of(a.host()), List.of(b.host()));
            var where = new Moving();
            where.node = a;
            var session = CounterSession.on(where);
            session.addAndGet(3);
            b.counter("sales").addAndGet(4);
            where.node = b;
            assertThrows(StaleReplicaException.class, session::get);
            sim.network().heal();
            sim.await("both copies agree", () -> b.counter("sales").get() == 7, CONVERGE);
            assertEquals(7, session.get());
            // A session of its own accepts the copy as it is, and starts from there.
            assertEquals(7, session.session().getAndSubtract(2));
        });
    }
}
