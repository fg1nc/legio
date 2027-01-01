package io.fginc.legio.sim;

import static io.fginc.legio.api.DistributedObjects.*;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.LegioConfig;
import io.fginc.legio.LegioNode;
import io.fginc.legio.Redundancy;
import io.fginc.legio.api.Legio;
import io.fginc.legio.api.LegioException;
import io.fginc.legio.api.LegioRingBuffer;
import io.fginc.legio.api.Services;
import io.fginc.legio.api.UnknownOutcomeException;
import io.fginc.legio.internal.data.DataMessages.Backup;
import io.fginc.legio.internal.data.DataMessages.Destroyed;
import io.fginc.legio.internal.store.InMemoryPartitionStore;
import io.fginc.legio.spi.PartitionStore;
import java.io.ByteArrayInputStream;
import java.io.DataInputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.SplittableRandom;
import java.util.TreeSet;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.UnaryOperator;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import org.junit.jupiter.api.Test;

/**
 * A destroyed object stays destroyed: whatever copy comes back, cut off meanwhile or restarted on its disk,
 * nobody reads an element of before the destruction again, and those written since stay.
 */
class DestroyedObjectsSimulationTest {
    private static final Duration WITHIN = Duration.ofMinutes(2);

    /**
     * The longest call of {@code destroy}: for the elements, then for the cursors of a topic, the members agree and the
     * partitions follow. Each of these four steps has an {@code operationTimeout}, and what it asks last may still
     * wait for a {@code callTimeout}.
     */
    private static final Duration DESTROY_RETURNS_WITHIN = LegioConfig.builder()
            .build()
            .operationTimeout()
            .plusMillis(200)
            .plus(LegioConfig.builder().build().callTimeout())
            .multipliedBy(4);

    /** Calls of {@code destroy} that suffice while one message in ten is lost. */
    private static final int ATTEMPTS = 20;

    private static final String NAME = "orders";
    private static final int ELEMENTS = 20;

    /** One type of object, written and read as text elements. */
    private enum Subject {
        MAPS(MAP) {
            @Override
            void write(Legio node, String element) throws Exception {
                node.map(NAME).put(element, element);
            }

            @Override
            Set<String> read(Legio node) throws Exception {
                return Set.copyOf(
                        ((LegioNode) node).<String, String>memberMap(NAME).keySet());
            }
        },
        QUEUES(QUEUE) {
            @Override
            void write(Legio node, String element) throws Exception {
                assertTrue(node.queue(NAME, 1000).offer(element));
            }

            @Override
            Set<String> read(Legio node) throws Exception {
                Set<String> elements = new TreeSet<>();
                String element;
                while ((element = node.queue(NAME, 1000).poll()) != null)
                    assertTrue(elements.add(element), "twice " + element);
                return elements;
            }
        },
        LISTS(LIST) {
            @Override
            void write(Legio node, String element) throws Exception {
                node.list(NAME).add(element);
            }

            @Override
            Set<String> read(Legio node) throws Exception {
                var elements = node.list(NAME).page(null, 1000).elements();
                assertEquals(elements.size(), Set.copyOf(elements).size(), "twice in " + elements);
                return Set.copyOf(elements);
            }
        },
        TOPICS(TOPIC) {
            @Override
            void write(Legio node, String element) throws Exception {
                node.topic(NAME, 1000).publish(element);
            }

            @Override
            Set<String> read(Legio node) throws Exception {
                Set<String> elements = new TreeSet<>();
                try (var feed = node.topic(NAME, 1000).subscribe()) {
                    Services.Event event;
                    while ((event = feed.poll()) != null) if (event.value() != null) elements.add(event.value());
                }
                return elements;
            }
        },
        MULTIMAPS(MULTIMAP) {
            @Override
            void write(Legio node, String element) throws Exception {
                node.multiMap(NAME).add("k" + element.charAt(element.length() - 1), element);
            }

            @Override
            Set<String> read(Legio node) throws Exception {
                Set<String> elements = new TreeSet<>();
                for (int k = 0; k < 10; k++) elements.addAll(node.multiMap(NAME).values("k" + k));
                return elements;
            }
        },
        RINGS(RING_BUFFER) {
            @Override
            void write(Legio node, String element) throws Exception {
                node.ringBuffer(NAME, 1000).add(element);
            }

            @Override
            Set<String> read(Legio node) throws Exception {
                return node.ringBuffer(NAME, 1000).read(LegioRingBuffer.OLDEST, 1000, Duration.ZERO).elements().stream()
                        .map(LegioRingBuffer.Element::value)
                        .collect(Collectors.toSet());
            }
        },
        REPLICATED(REPLICATED_MAP) {
            @Override
            void write(Legio node, String element) throws Exception {
                node.replicatedMap(NAME).put(element, element);
            }

            @Override
            Set<String> read(Legio node) throws Exception {
                return Set.copyOf(((LegioNode) node)
                        .<String, String>memberReplicatedMap(NAME)
                        .keySet());
            }
        },
        SETS(SET) {
            @Override
            void write(Legio node, String element) throws Exception {
                node.crdtSet(NAME).add(element);
            }

            @Override
            Set<String> read(Legio node) throws Exception {
                return Set.copyOf(node.crdtSet(NAME).values());
            }
        },
        /** The total counts the elements: the reading is that number. */
        COUNTERS(COUNTER) {
            @Override
            void write(Legio node, String element) throws Exception {
                node.counter(NAME).incrementAndGet();
            }

            @Override
            Set<String> read(Legio node) throws Exception {
                return Set.of(String.valueOf(node.counter(NAME).get()));
            }
        };

        final String type;

        Subject(String type) {
            this.type = type;
        }

        abstract void write(Legio node, String element) throws Exception;

        abstract Set<String> read(Legio node) throws Exception;

        /** Whether an element written far from the destruction, after it, belongs to the new object. */
        boolean keepsLaterWrites() {
            return this == MAPS || this == REPLICATED || this == SETS;
        }

        boolean copiedEverywhere() {
            return this == REPLICATED || this == SETS || this == COUNTERS;
        }

        Set<String> expected(Set<String> elements) {
            return this == COUNTERS ? Set.of(String.valueOf(elements.size())) : elements;
        }
    }

    private static Set<String> elements(String prefix) {
        return IntStream.range(0, ELEMENTS).mapToObj(i -> prefix + i).collect(Collectors.toCollection(TreeSet::new));
    }

    /** Writes from any of the nodes. */
    private static Set<String> write(SplittableRandom random, Subject subject, String prefix, SimNode... nodes)
            throws Exception {
        for (String element : elements(prefix)) subject.write(nodes[random.nextInt(nodes.length)].memberApi(), element);
        return elements(prefix);
    }

    private static boolean destroy(SimNode node, Subject subject) {
        return node.memberApi().objects().destroy(subject.type, NAME);
    }

    private static boolean tryToDestroy(SimNode node, Subject subject) {
        try {
            destroy(node, subject);
            return true;
        } catch (LegioException refusedOrNotConfirmed) {
            return false;
        }
    }

    private static Simulation.Builder members(Simulation.Builder b) {
        return members(b, Duration.ofMinutes(10));
    }

    private static Simulation.Builder members(Simulation.Builder b, Duration tombstoneTtl) {
        return b.clockSkew(Duration.ofSeconds(2))
                .nodes(c -> c.partitionCount(7)
                        .backupCount(2)
                        .tombstoneTtl(tombstoneTtl)
                        .persistentMaps(NAME)
                        .persistenceSync(LegioConfig.PersistenceSync.ALWAYS));
    }

    private static void settled(Simulation sim, SimNode... nodes) {
        sim.awaitMembers(nodes.length, nodes);
        SimulatedClusterTest.awaitRedundancy(sim, nodes[0], Redundancy.SAFE);
        sim.runFor(Duration.ofSeconds(40)); // past an anti-entropy round
    }

    private static void assertHolds(Subject subject, Set<String> expected, List<SimNode> nodes, SplittableRandom random)
            throws Exception {
        if (subject.copiedEverywhere())
            for (SimNode node : nodes)
                assertEquals(
                        subject.expected(expected), subject.read(node.memberApi()), subject + " on " + node.host());
        else
            assertEquals(
                    subject.expected(expected),
                    new TreeSet<>(
                            subject.read(nodes.get(random.nextInt(nodes.size())).memberApi())),
                    subject.toString());
    }

    /** Each scenario goes through every type in turn, so that a few seeds meet them all. */
    private static void eachSubject(ScenarioOf scenario) {
        eachSubject(Seeds.plus(), scenario);
    }

    private static void eachSubject(Seeds.Plus seeds, ScenarioOf scenario) {
        for (Subject subject : Subject.values())
            seeds.check(DestroyedObjectsSimulationTest::members, sim -> {
                try {
                    scenario.run(sim, new SplittableRandom(sim.seed()), subject);
                } catch (AssertionError | Exception e) {
                    throw new AssertionError(subject + ": " + e.getMessage(), e);
                }
            });
    }

    @FunctionalInterface
    private interface ScenarioOf {
        void run(Simulation sim, SplittableRandom random, Subject subject) throws Exception;
    }

    @Test
    void aMemberCutOffDuringTheDestructionBringsNothingBack() {
        eachSubject((sim, random, subject) -> {
            SimNode a = sim.start(), b = sim.start(), c = sim.start(), alone = sim.start();
            sim.awaitMembers(4, a, b, c, alone);
            SimulatedClusterTest.awaitRedundancy(sim, a, Redundancy.SAFE);
            write(random, subject, "old", a, b, c, alone);
            sim.runFor(Duration.ofSeconds(6));
            sim.partition(List.of(alone), List.of(a, b, c));
            sim.awaitMembers(3, a, b, c);
            sim.awaitMembers(1, alone);
            write(random, subject, "cut", alone);
            sim.runFor(Duration.ofSeconds(5)); // past the skew of the clocks
            assertTrue(destroy(a, subject), "there was something");
            assertFalse(destroy(b, subject), "nothing is left");
            assertHolds(subject, Set.of(), List.of(a, b, c), random);
            Set<String> expected = new TreeSet<>();
            boolean recreated = random.nextBoolean();
            if (recreated) expected.addAll(write(random, subject, "new", a, b, c));
            sim.runFor(Duration.ofSeconds(5));
            if (random.nextBoolean()) {
                var late = write(random, subject, "late", alone);
                if (subject.keepsLaterWrites()) expected.addAll(late);
            }
            sim.heal();
            settled(sim, a, b, c, alone);
            assertHolds(subject, expected, List.of(a, b, c, alone), random);
        });
    }

    @Test
    void aMemberThatRestartsOnItsDiskBringsNothingBack() {
        eachSubject((sim, random, subject) -> {
            SimNode a = sim.start(), b = sim.start(), stale = sim.start();
            sim.awaitMembers(3, a, b, stale);
            SimulatedClusterTest.awaitRedundancy(sim, a, Redundancy.SAFE);
            write(random, subject, "old", a, b, stale);
            sim.runFor(Duration.ofSeconds(6));
            stale.crash();
            if (random.nextBoolean()) sim.powerLoss(stale.host());
            sim.awaitMembers(2, a, b);
            assertTrue(destroy(a, subject));
            Set<String> expected = new TreeSet<>(write(random, subject, "new", a, b));
            SimNode back = sim.start(stale.host());
            settled(sim, a, b, back);
            assertHolds(subject, expected, List.of(a, b, back), random);
        });
    }

    /**
     * The others forgot the destruction, {@code tombstoneTtl} after it. A member that was away for less than that
     * still has it, on its disk or in memory: it removes nothing written meanwhile.
     */
    @Test
    void aDestructionThatTheOthersForgotRemovesNothingWrittenSince() {
        for (Subject subject : Subject.values())
            Seeds.check(b -> members(b, Duration.ofMinutes(1)), sim -> {
                var random = new SplittableRandom(sim.seed());
                try {
                    SimNode a = sim.start(), b = sim.start(), away = sim.start();
                    sim.awaitMembers(3, a, b, away);
                    SimulatedClusterTest.awaitRedundancy(sim, a, Redundancy.SAFE);
                    write(random, subject, "old", a, b, away);
                    sim.runFor(Duration.ofSeconds(6));
                    assertTrue(destroy(a, subject));
                    sim.runFor(Duration.ofSeconds(25));
                    boolean restarts = random.nextBoolean();
                    if (restarts) away.crash();
                    else sim.partition(List.of(away), List.of(a, b));
                    sim.awaitMembers(2, a, b);
                    sim.runFor(Duration.ofSeconds(random.nextInt(32, 48)));
                    Set<String> expected = write(random, subject, "new", a, b);
                    if (restarts) away = sim.start(away.host());
                    else sim.heal();
                    settled(sim, a, b, away);
                    assertHolds(subject, expected, List.of(a, b, away), random);
                } catch (AssertionError | Exception e) {
                    throw new AssertionError(subject + ": " + e.getMessage(), e);
                }
            });
    }

    /** Everybody restarts on its disk, the member that missed the destruction first or last. */
    @Test
    void aWholeRestartOnTheDisksBringsNothingBack() {
        Seeds.check(DestroyedObjectsSimulationTest::members, sim -> {
            var random = new SplittableRandom(sim.seed());
            SimNode a = sim.start(), b = sim.start(), stale = sim.start();
            sim.awaitMembers(3, a, b, stale);
            SimulatedClusterTest.awaitRedundancy(sim, a, Redundancy.SAFE);
            write(random, Subject.MAPS, "old", a, b, stale);
            sim.runFor(Duration.ofSeconds(2));
            stale.crash();
            sim.powerLoss(stale.host());
            sim.awaitMembers(2, a, b);
            assertTrue(destroy(b, Subject.MAPS));
            Set<String> expected =
                    new TreeSet<>(random.nextBoolean() ? write(random, Subject.MAPS, "new", a, b) : Set.of());
            sim.runFor(Duration.ofSeconds(2));
            for (SimNode node : List.of(a, b)) {
                node.crash();
                sim.powerLoss(node.host());
            }
            List<SimNode> back = new ArrayList<>();
            var hosts = random.nextBoolean()
                    ? List.of(stale.host(), a.host(), b.host())
                    : List.of(b.host(), a.host(), stale.host());
            for (String host : hosts) {
                back.add(sim.start(host));
                sim.runFor(Duration.ofMillis(random.nextInt(600)));
            }
            settled(sim, back.toArray(SimNode[]::new));
            assertHolds(Subject.MAPS, expected, back, random);
        });
    }

    /** Members crash and come back while others destroy: whoever destroys calls again until it is told. */
    @Test
    void aDestructionRepeatedThroughCrashesEndsWithNothing() {
        eachSubject(Seeds.plus(20270101019L), (sim, random, subject) -> {
            List<SimNode> nodes = new ArrayList<>(List.of(sim.start(), sim.start(), sim.start(), sim.start()));
            sim.awaitMembers(4, nodes.toArray(SimNode[]::new));
            SimulatedClusterTest.awaitRedundancy(sim, nodes.getFirst(), Redundancy.SAFE);
            write(random, subject, "old", nodes.toArray(SimNode[]::new));
            sim.runFor(Duration.ofSeconds(6));
            sim.network().lossRate(0.1);
            SimNode caller = nodes.getFirst();
            var done = new CompletableFuture<Void>();
            caller.run("destroyer", () -> {
                for (int attempt = 0; attempt < ATTEMPTS; attempt++) {
                    Duration called = sim.scheduler().elapsed();
                    boolean destroyed = tryToDestroy(caller, subject);
                    Duration took = sim.scheduler().elapsed().minus(called);
                    if (took.compareTo(DESTROY_RETURNS_WITHIN) > 0) {
                        done.completeExceptionally(new AssertionError("a call took " + took));
                        return;
                    }
                    if (destroyed) {
                        done.complete(null);
                        return;
                    }
                    caller.sleep(Duration.ofMillis(500));
                }
                done.completeExceptionally(new AssertionError("never destroyed"));
            });
            sim.runFor(Duration.ofMillis(random.nextInt(20)));
            SimNode victim = nodes.get(1 + random.nextInt(3));
            victim.crash();
            sim.result(done, DESTROY_RETURNS_WITHIN.plusMillis(500).multipliedBy(ATTEMPTS));
            sim.network().lossRate(0);
            nodes.set(nodes.indexOf(victim), sim.start(victim.host()));
            settled(sim, nodes.toArray(SimNode[]::new));
            assertHolds(subject, Set.of(), nodes, random);
            Set<String> expected = write(random, subject, "new", nodes.toArray(SimNode[]::new));
            sim.runFor(Duration.ofSeconds(10));
            assertHolds(subject, expected, nodes, random);
        });
    }

    /** Loses what the primaries send to the other copies. */
    private static void loseBackups(Simulation sim) {
        sim.network().dropRequests((from, bytes) -> ByteBuffer.wrap(bytes).getShort() == Backup.TYPE.id());
    }

    private static CompletableFuture<Boolean> destroying(SimNode node, Subject subject) {
        var done = new CompletableFuture<Boolean>();
        node.run("destroyer", () -> {
            try {
                done.complete(destroy(node, subject));
            } catch (Throwable failure) {
                done.completeExceptionally(failure);
            }
        });
        return done;
    }

    /** The primaries lose their copies for a while. Any member may stop as soon as the destruction has returned. */
    @Test
    void aDestructionThatReturnedOutlivesAnyMember() {
        eachSubject((sim, random, subject) -> {
            if (subject.copiedEverywhere()) return;
            List<SimNode> nodes = new ArrayList<>(List.of(sim.start(), sim.start(), sim.start(), sim.start()));
            sim.awaitMembers(4, nodes.toArray(SimNode[]::new));
            SimulatedClusterTest.awaitRedundancy(sim, nodes.getFirst(), Redundancy.SAFE);
            write(random, subject, "old", nodes.toArray(SimNode[]::new));
            sim.runFor(Duration.ofSeconds(6));
            loseBackups(sim);
            var done = destroying(nodes.get(random.nextInt(4)), subject);
            for (int i = 0; i < 60 && !done.isDone(); i++) sim.runFor(Duration.ofMillis(100));
            if (!done.isDone()) {
                sim.network().dropRequests(null);
                assertTrue(sim.result(done, WITHIN), "there was something");
            }
            nodes.remove(random.nextInt(4)).crash();
            sim.network().dropRequests(null);
            settled(sim, nodes.toArray(SimNode[]::new));
            assertHolds(subject, Set.of(), nodes, random);
        });
    }

    @Test
    void aDestructionThatNoOtherCopyConfirmsHasAnUnknownOutcome() {
        Seeds.check(DestroyedObjectsSimulationTest::members, sim -> {
            var random = new SplittableRandom(sim.seed());
            SimNode a = sim.start(), b = sim.start(), c = sim.start();
            sim.awaitMembers(3, a, b, c);
            SimulatedClusterTest.awaitRedundancy(sim, a, Redundancy.SAFE);
            write(random, Subject.MAPS, "old", a, b, c);
            loseBackups(sim);
            var first = destroying(a, Subject.MAPS);
            sim.await("the answer", first::isDone, WITHIN);
            assertInstanceOf(UnknownOutcomeException.class, first.exceptionNow());
            sim.network().dropRequests(null);
            assertFalse(sim.result(destroying(a, Subject.MAPS), WITHIN), "only the copies were left to tell");
            assertHolds(Subject.MAPS, Set.of(), List.of(a, b, c), random);
        });
    }

    /** Whether a message is the answer of a member that destroyed something, not only said that it would. */
    private static boolean namesPartitions(byte[] message) {
        if (ByteBuffer.wrap(message).getShort() != Destroyed.TYPE.id()) return false;
        int header = Short.BYTES + Long.BYTES; // the type, then the clock of the sender
        try (var body = new DataInputStream(new ByteArrayInputStream(message, header, message.length - header))) {
            return !Destroyed.TYPE.reader().read(body).partitions().isEmpty();
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    /** The members destroy, and their first answers are lost: the caller asks again. */
    @Test
    void aRepeatedRequestStillTellsWhetherThereWasSomething() {
        Seeds.check(DestroyedObjectsSimulationTest::members, sim -> {
            var random = new SplittableRandom(sim.seed());
            SimNode a = sim.start(), b = sim.start(), c = sim.start();
            sim.awaitMembers(3, a, b, c);
            SimulatedClusterTest.awaitRedundancy(sim, a, Redundancy.SAFE);
            boolean something = random.nextBoolean();
            if (something) write(random, Subject.MAPS, "old", a, b, c);
            sim.runFor(Duration.ofSeconds(6));
            var lost = new AtomicInteger();
            sim.network().dropAnswers(bytes -> namesPartitions(bytes) && lost.incrementAndGet() <= 2);
            assertEquals(something, sim.result(destroying(a, Subject.MAPS), WITHIN));
            assertEquals(2, Math.min(2, lost.get()), "no answer was lost");
        });
    }

    /** On every copy: the elements, their removal markers, the positions of the readers, then the destruction itself. */
    @Test
    void aDestructionGivesTheMemoryBack() {
        List<PartitionStore> stores = new CopyOnWriteArrayList<>();
        UnaryOperator<Simulation.Builder> watched = b -> b.nodes(c -> c.partitionCount(7)
                .backupCount(2)
                .tombstoneTtl(Duration.ofSeconds(30))
                .partitionStore(n -> {
                    stores.add(new InMemoryPartitionStore(n));
                    return stores.getLast();
                }));
        for (Subject subject : Subject.values()) {
            if (subject.copiedEverywhere()) continue;
            Seeds.check(watched, sim -> {
                stores.clear();
                try {
                    var random = new SplittableRandom(sim.seed());
                    SimNode a = sim.start(), b = sim.start(), c = sim.start();
                    sim.awaitMembers(3, a, b, c);
                    SimulatedClusterTest.awaitRedundancy(sim, a, Redundancy.SAFE);
                    write(random, subject, "old", a, b, c);
                    if (subject == Subject.TOPICS)
                        assertEquals(
                                "old0",
                                a.<String>topic(NAME, 1000).subscribe("reader").poll());
                    assertTrue(held(stores, false) > 0);
                    assertTrue(destroy(b, subject));
                    sim.runFor(Duration.ofSeconds(2));
                    assertEquals(0, held(stores, false), subject + " right after the destruction");
                    assertTrue(held(stores, true) > 0, "the destruction is remembered");
                    sim.runFor(Duration.ofSeconds(60));
                    assertEquals(0, held(stores, true), subject + " once nobody can bring an old copy back");
                } catch (Exception e) {
                    throw new AssertionError(e);
                }
            });
        }
    }

    /** How many versions the copies hold, removal markers included. */
    private static int held(List<PartitionStore> stores, boolean destructions) {
        int[] held = {0};
        for (PartitionStore store : stores)
            for (int p = 0; p < 7; p++)
                for (String map : store.maps(p))
                    if (destructions || !map.equals("__legio.destroyed")) store.forEach(p, map, entry -> held[0]++);
        return held[0];
    }

    /** Writers never stop: an element acknowledged after the destruction returned is never lost. */
    @Test
    void writesAfterADestructionStay() {
        eachSubject((sim, random, subject) -> {
            SimNode a = sim.start(), b = sim.start(), c = sim.start();
            sim.awaitMembers(3, a, b, c);
            SimulatedClusterTest.awaitRedundancy(sim, a, Redundancy.SAFE);
            Set<String> expected = Set.of();
            for (int round = 0; round < 4; round++) {
                assertEquals(round > 0, destroy(List.of(a, b, c).get(random.nextInt(3)), subject));
                expected = write(random, subject, "round" + round + "-", a, b, c);
            }
            sim.runFor(Duration.ofSeconds(8));
            var statistics = b.memberApi().objects().statistics(subject.type, NAME);
            assertTrue(statistics.cluster().size() + statistics.local().size() > 0, statistics.toString());
            assertEquals(
                    List.of(new Ref(subject.type, NAME)),
                    c.memberApi().objects().list(subject.type).objects());
            assertHolds(subject, expected, List.of(a, b, c), random);
        });
    }
}
