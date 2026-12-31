package io.fginc.legio.sim;

import static io.fginc.legio.api.DistributedObjects.*;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.CpSubsystem;
import io.fginc.legio.api.Codec;
import io.fginc.legio.api.LegioException;
import io.fginc.legio.cp.CpMaps;
import io.fginc.legio.cp.CpStructures;
import io.fginc.legio.raft.RaftGroup;
import io.fginc.legio.raft.RaftProbe;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.SplittableRandom;
import java.util.concurrent.CompletableFuture;
import java.util.function.UnaryOperator;
import org.junit.jupiter.api.Test;

/**
 * The destruction of strongly consistent objects, 3 CP members and 2 other members: it goes through the log of
 * their group, so neither a new leader nor a CP member that missed it shows the old object again.
 */
class SimulatedCpDestructionTest {
    private static final Duration WITHIN = Duration.ofSeconds(90);
    private static final String NAME = "orders";

    private static final UnaryOperator<Simulation.Builder> CP =
            b -> b.nodes(n -> n.cpMemberCount(3).operationTimeout(Duration.ofSeconds(5)));

    private static final UnaryOperator<Simulation.Builder> PERSISTENT_CP = b -> b.nodes(n -> n.cpMemberCount(3)
            .operationTimeout(Duration.ofSeconds(5))
            .persistentMaps("kept")
            .persistenceDir(Path.of(Simulation.MAPS_DIR).toAbsolutePath()));

    /** One type of object, that holds a number. An object that does not exist reads as zero. */
    private enum Subject {
        LONGS(ATOMIC_LONG) {
            @Override
            void write(CpSubsystem cp, int value) {
                cp.atomicLong(NAME).set(value);
            }

            @Override
            int read(CpSubsystem cp) {
                return (int) cp.atomicLong(NAME).get();
            }
        },
        REFERENCES(ATOMIC_REFERENCE) {
            @Override
            void write(CpSubsystem cp, int value) {
                cp.atomicReference(NAME, Codec.TEXT).set("" + value);
            }

            @Override
            int read(CpSubsystem cp) {
                String value = cp.atomicReference(NAME, Codec.TEXT).get();
                return value == null ? 0 : Integer.parseInt(value);
            }
        },
        SEMAPHORES(SEMAPHORE) {
            @Override
            void write(CpSubsystem cp, int value) {
                cp.semaphore(NAME).init(value);
            }

            @Override
            int read(CpSubsystem cp) {
                return cp.semaphore(NAME).availablePermits();
            }
        },
        MAPS(CP_MAP) {
            @Override
            void write(CpSubsystem cp, int value) {
                cp.<String, Integer>map(NAME).set("k", value);
            }

            @Override
            int read(CpSubsystem cp) {
                Integer value = cp.<String, Integer>map(NAME).get("k");
                return value == null ? 0 : value;
            }
        };

        final String type;

        Subject(String type) {
            this.type = type;
        }

        abstract void write(CpSubsystem cp, int value);

        abstract int read(CpSubsystem cp);

        RaftGroup group(SimNode node) {
            return this == MAPS
                    ? node.raftGroups().group(CpMaps.GROUP, CpMaps::stateMachine)
                    : node.raftGroups().group(CpStructures.GROUP, CpStructures::stateMachine);
        }

        SimNode leader(List<SimNode> nodes) {
            SimNode best = null;
            for (SimNode n : nodes)
                if (RaftProbe.leading(group(n))
                        && (best == null || RaftProbe.term(group(n)) > RaftProbe.term(group(best)))) best = n;
            return best;
        }
    }

    @FunctionalInterface
    private interface ScenarioOf {
        void run(Simulation sim, SplittableRandom random, Subject subject, List<SimNode> nodes);
    }

    private static void eachSubject(UnaryOperator<Simulation.Builder> setup, ScenarioOf scenario) {
        for (Subject subject : Subject.values())
            Seeds.check(setup, sim -> {
                List<SimNode> nodes = new ArrayList<>();
                for (int i = 0; i < 5; i++) nodes.add(sim.start());
                sim.awaitMembers(5, nodes.toArray(SimNode[]::new));
                sim.await("a leader", () -> subject.leader(nodes) != null, WITHIN);
                scenario.run(sim, new SplittableRandom(sim.seed()), subject, nodes);
            });
    }

    /** Destroys on a thread of {@code node}, again after each failure. */
    private static CompletableFuture<Void> destroyUntilTold(SimNode node, Subject subject) {
        var done = new CompletableFuture<Void>();
        node.run("destroyer", () -> {
            for (int attempt = 0; attempt < 15; attempt++) {
                try {
                    node.memberApi().objects().destroy(subject.type, NAME);
                    done.complete(null);
                    return;
                } catch (LegioException again) {
                    node.sleep(Duration.ofMillis(300));
                }
            }
            done.completeExceptionally(new AssertionError("never destroyed"));
        });
        return done;
    }

    @Test
    void aLeaderThatCrashesDuringTheDestructionBringsNothingBack() {
        eachSubject(CP, (sim, random, subject, nodes) -> {
            subject.write(nodes.getFirst().cp(), 7);
            SimNode leader = subject.leader(nodes);
            List<SimNode> alive = nodes.stream().filter(n -> n != leader).toList();
            sim.network().lossRate(0.05);
            var done = destroyUntilTold(alive.get(random.nextInt(alive.size())), subject);
            sim.runFor(Duration.ofMillis(random.nextInt(15)));
            leader.crash();
            sim.result(done, WITHIN);
            sim.network().lossRate(0);
            sim.await("a new leader", () -> subject.leader(alive) != null, WITHIN);
            sim.runFor(Duration.ofSeconds(5));
            for (SimNode n : alive) assertEquals(0, subject.read(n.cp()), subject + " on " + n);
            var objects = alive.getFirst().memberApi().objects();
            assertEquals(List.of(), objects.list(subject.type).objects());
            subject.write(alive.getLast().cp(), 3);
            for (SimNode n : alive) assertEquals(3, subject.read(n.cp()), subject + " on " + n);
            assertEquals(
                    List.of(new Ref(subject.type, NAME)),
                    objects.list(subject.type).objects());
        });
    }

    @Test
    void aCpMemberCutOffDuringTheDestructionBringsNothingBack() {
        eachSubject(CP, (sim, random, subject, nodes) -> {
            subject.write(nodes.getFirst().cp(), 7);
            // The leader itself half of the time: the others elect a new one.
            List<String> peers = RaftProbe.peers(subject.group(subject.leader(nodes)));
            SimNode alone = random.nextBoolean()
                    ? subject.leader(nodes)
                    : nodes.stream()
                            .filter(n -> peers.contains(RaftProbe.selfId(subject.group(n))))
                            .skip(random.nextInt(3))
                            .findFirst()
                            .orElseThrow();
            List<SimNode> rest = nodes.stream().filter(n -> n != alone).toList();
            sim.partition(List.of(alone), rest);
            assertThrows(
                    LegioException.class,
                    () -> alone.memberApi().objects().destroy(subject.type, NAME),
                    "no majority on this side");
            sim.result(destroyUntilTold(rest.get(random.nextInt(4)), subject), WITHIN);
            boolean recreated = random.nextBoolean();
            if (recreated) subject.write(rest.getFirst().cp(), 3);
            sim.heal();
            sim.awaitMembers(5, nodes.toArray(SimNode[]::new));
            sim.runFor(Duration.ofSeconds(10));
            for (SimNode n : nodes) assertEquals(recreated ? 3 : 0, subject.read(n.cp()), subject + " on " + n);
        });
    }

    @Test
    void aRestartOfTheWholeClusterBringsNothingBack() {
        eachSubject(PERSISTENT_CP, (sim, random, subject, nodes) -> {
            subject.write(nodes.getFirst().cp(), 7);
            sim.runFor(Duration.ofSeconds(1));
            // One of the members misses the destruction, and restarts first or last.
            SimNode stale = nodes.get(random.nextInt(5));
            List<SimNode> others = new ArrayList<>(nodes);
            others.remove(stale);
            stale.crash();
            sim.result(destroyUntilTold(others.getFirst(), subject), WITHIN);
            boolean recreated = random.nextBoolean();
            if (recreated) subject.write(others.getLast().cp(), 3);
            others.forEach(SimNode::crash);
            others.add(random.nextBoolean() ? 0 : 4, stale);
            List<SimNode> back = new ArrayList<>();
            for (SimNode n : others) back.add(sim.start(n.host()));
            sim.awaitMembers(5, back.toArray(SimNode[]::new));
            sim.await("a leader", () -> subject.leader(back) != null, WITHIN);
            for (SimNode n : back) assertEquals(recreated ? 3 : 0, subject.read(n.cp()), subject + " on " + n);
        });
    }

    /** A destruction must not tell the waiters of a latch that everything was counted. */
    @Test
    void aLatchAboveZeroIsNotDestroyed() {
        Seeds.check(CP, sim -> {
            List<SimNode> nodes = new ArrayList<>();
            for (int i = 0; i < 5; i++) nodes.add(sim.start());
            sim.awaitMembers(5, nodes.toArray(SimNode[]::new));
            sim.await("a leader", () -> Subject.LONGS.leader(nodes) != null, WITHIN);
            var objects = nodes.getLast().memberApi().objects();
            var latch = nodes.getFirst().cp().countDownLatch(NAME);
            assertTrue(latch.trySetCount(2));
            var waited = new CompletableFuture<Boolean>();
            nodes.get(1).run("waiter", () -> {
                try {
                    waited.complete(nodes.get(1).cp().countDownLatch(NAME).await(Duration.ofSeconds(60)));
                } catch (Throwable e) {
                    waited.completeExceptionally(e);
                }
            });
            sim.runFor(Duration.ofSeconds(1));
            if (new SplittableRandom(sim.seed()).nextBoolean()) latch.countDown();
            int left = latch.getCount();
            assertEquals(
                    List.of(new Ref(COUNT_DOWN_LATCH, NAME)), objects.list().objects());
            assertThrows(IllegalStateException.class, () -> objects.destroy(COUNT_DOWN_LATCH, NAME));
            sim.runFor(Duration.ofSeconds(1));
            assertFalse(waited.isDone());
            assertEquals(left, latch.getCount());
            for (int i = 0; i < left; i++) latch.countDown();
            assertTrue(sim.result(waited, WITHIN));
            assertFalse(objects.destroy(COUNT_DOWN_LATCH, NAME), "nothing is left at zero");
            assertEquals(List.of(), objects.list().objects());
        });
    }

    @Test
    void aLockOrPermitsInUseAreNotDestroyed() {
        Seeds.check(CP, sim -> {
            List<SimNode> nodes = new ArrayList<>();
            for (int i = 0; i < 5; i++) nodes.add(sim.start());
            sim.awaitMembers(5, nodes.toArray(SimNode[]::new));
            sim.await("a leader", () -> Subject.LONGS.leader(nodes) != null, WITHIN);
            SimNode holder = nodes.getFirst();
            var objects = nodes.getLast().memberApi().objects();
            long token = holder.cp().lock(NAME).lock();
            holder.cp().semaphore(NAME).init(2);
            holder.cp().semaphore(NAME).acquire();
            assertEquals(
                    Set.of(new Ref(LOCK, NAME), new Ref(SEMAPHORE, NAME)),
                    Set.copyOf(objects.list().objects()));
            assertThrows(IllegalStateException.class, () -> objects.destroy(LOCK, NAME));
            assertThrows(IllegalStateException.class, () -> objects.destroy(SEMAPHORE, NAME));
            assertTrue(holder.cp().lock(NAME).isLocked());
            assertEquals(1, holder.cp().semaphore(NAME).availablePermits());
            holder.cp().lock(NAME).unlock();
            holder.cp().semaphore(NAME).release();
            objects.destroy(LOCK, NAME);
            assertTrue(objects.destroy(SEMAPHORE, NAME));
            assertFalse(objects.destroy(SEMAPHORE, NAME));
            assertEquals(0, holder.cp().semaphore(NAME).availablePermits());
            assertTrue(nodes.get(1).cp().lock(NAME).lock() > token, "tokens keep growing");
        });
    }
}
