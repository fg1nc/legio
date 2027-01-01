package io.fginc.legio.sim;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.internal.cluster.MemberRecord;
import io.fginc.legio.internal.cluster.MemberState;
import io.fginc.legio.internal.cluster.MembershipListener;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Predicate;
import java.util.stream.Stream;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Test;

/**
 * SWIM failure detection and dissemination, on simulated nodes with the default timings (probe 1 s,
 * probe timeout 500 ms, 3 indirect probes, suspicion timeout 5 s, push-pull 5 s), over many seeds.
 * Bounds are in virtual time; the worst case seen over the seeds is logged at the end.
 */
class SwimSimulationTest {

    private static final System.Logger LOG = System.getLogger(SwimSimulationTest.class.getName());

    /**
     * Detection bound of a member that stopped answering without closing its port: a probe reaches it
     * within a round, the verdict falls one period later, the suspicion spreads in a few periods, then
     * each node's own 5 s suspicion timeout.
     */
    private static final Duration SILENCE_BOUND = Duration.ofSeconds(11);
    /**
     * Detection bound of a killed process in a cluster at rest: a probe reaches it within a round and is
     * refused, then the confirmation takes one probe timeout on every member.
     */
    private static final Duration CRASH_BOUND = Duration.ofSeconds(5);
    /**
     * The same when requests are on their way to it: only the confirmation is left, done twice when the
     * victim published something just before.
     */
    private static final Duration BUSY_CRASH_BOUND = Duration.ofMillis(1200);

    /**
     * Spread bound for one change among 10 nodes, from the resume (1 s periods, 4·⌈log₂ 11⌉ sends):
     * over 1000 seeds the median is 3 periods and the longest 6; two periods of margin.
     */
    private static final Duration SPREAD_BOUND = Duration.ofSeconds(8);

    private static final AtomicLong worstDetection = new AtomicLong();
    private static final AtomicLong worstBusyDetection = new AtomicLong();
    private static final AtomicLong worstSpread = new AtomicLong();

    @AfterAll
    static void logWorstCases() {
        LOG.log(
                System.Logger.Level.INFO,
                "Worst crash detection by all members: " + worstDetection.get()
                        + " ms, " + worstBusyDetection.get()
                        + " ms when it is in use; worst spread of a refutation to 10 nodes by gossip alone: "
                        + worstSpread.get()
                        + " ms");
    }

    @Test
    void aPausedNodeIsSuspectedThenRefutesAndIsNeverDeclaredDead() {
        Seeds.check(sim -> {
            SimNode a = sim.start();
            SimNode b = sim.start();
            SimNode c = sim.start();
            sim.awaitMembers(3, a, b, c);
            List<MemberRecord> heard = listen(a, b);

            c.pause();
            sim.runFor(Duration.ofSeconds(3));
            c.resume();

            String uuid = c.member().uuid();
            sim.await(
                    "c alive again, with a higher incarnation",
                    () -> recordsOf(uuid, a, b).stream()
                            .allMatch(r -> r.state() == MemberState.ALIVE && r.incarnation() >= 1),
                    Duration.ofSeconds(30));
            assertTrue(heard.stream().anyMatch(about(uuid, MemberState.SUSPECT)), "c was suspected while paused");
            assertTrue(
                    heard.stream()
                            .noneMatch(r -> r.uuid().equals(uuid) && !r.state().counted()),
                    "c was never removed: " + heard);
            sim.awaitMembers(3, a, b, c);
        });
    }

    @Test
    void anIndirectProbeSavesAMemberWhoseDirectLinkIsCut() {
        Seeds.check(sim -> {
            SimNode a = sim.start();
            SimNode b = sim.start();
            SimNode c = sim.start();
            sim.awaitMembers(3, a, b, c);
            // Every member has heard the final reference of the three: a stable cluster publishes nothing more.
            sim.await(
                    "references published",
                    () -> Stream.of(a, b, c).allMatch(n -> n.node().side().settled()),
                    Duration.ofMinutes(1));
            List<MemberRecord> heard = listen(a, b, c);

            sim.partition(List.of(a), List.of(c));
            // About 30 probes from a to c and back, each failing directly, over 12 suspicion timeouts.
            sim.runFor(Duration.ofMinutes(1));

            assertEquals(List.of(), heard, "no member state changed");
            sim.awaitMembers(3, a, b, c);
        });
    }

    @Test
    void aCrashedNodeIsDeclaredDeadByEveryMemberWithinABoundedTime() {
        Seeds.plus(552).check(sim -> {
            List<SimNode> nodes = new ArrayList<>(sim.startTogether(5));
            sim.awaitMembers(5, nodes.toArray(SimNode[]::new));
            SimNode victim = nodes.remove(sim.seed() % 5 == 0 ? 0 : 4);

            Duration crashedAt = sim.scheduler().elapsed();
            victim.crash();
            sim.awaitMembers(4, nodes.toArray(SimNode[]::new));
            Duration took = sim.scheduler().elapsed().minus(crashedAt);
            worstDetection.accumulateAndGet(took.toMillis(), Math::max);
            assertTrue(took.compareTo(CRASH_BOUND) <= 0, "detected in " + took.toMillis() + " ms");
        });
    }

    @Test
    void aCrashedNodeInUseIsDeclaredDeadOnceConfirmed() {
        Seeds.check(sim -> {
            List<SimNode> nodes = new ArrayList<>(sim.startTogether(4));
            sim.awaitMembers(4, nodes.toArray(SimNode[]::new));
            SimNode victim = nodes.remove(3);
            for (SimNode node : nodes) {
                node.run("traffic", () -> {
                    for (int i = 0; ; i++) {
                        node.map("m").set(node.host() + i % 100, i);
                        node.sleep(Duration.ofMillis(10));
                    }
                });
            }
            sim.runFor(Duration.ofSeconds(2));

            Duration crashedAt = sim.scheduler().elapsed();
            victim.crash();
            sim.awaitMembers(3, nodes.toArray(SimNode[]::new));
            Duration took = sim.scheduler().elapsed().minus(crashedAt);
            worstBusyDetection.accumulateAndGet(took.toMillis(), Math::max);
            assertTrue(took.compareTo(BUSY_CRASH_BOUND) <= 0, "detected in " + took.toMillis() + " ms");
        });
    }

    @Test
    void aSilentNodeKeepsItsWholeSuspicionTimeoutEvenInUse() {
        Seeds.check(sim -> {
            SimNode a = sim.start();
            SimNode b = sim.start();
            SimNode c = sim.start();
            sim.awaitMembers(3, a, b, c);
            a.run("traffic", () -> {
                for (int i = 0; ; i++) {
                    try {
                        a.map("m").set("k" + i % 100, i);
                    } catch (RuntimeException expected) {
                        // its owner is the silent member
                    }
                    a.sleep(Duration.ofMillis(10));
                }
            });

            if (sim.seed() % 2 == 0) {
                c.pause();
            } else {
                sim.network().isolate(c.host());
            }
            Duration silentAt = sim.scheduler().elapsed();
            sim.runFor(Duration.ofMillis(4900));
            assertEquals(3, a.members().size(), "still counted by a");
            assertEquals(3, b.members().size(), "still counted by b");
            sim.awaitMembers(2, a, b);
            Duration took = sim.scheduler().elapsed().minus(silentAt);
            assertTrue(took.compareTo(SILENCE_BOUND) <= 0, "detected in " + took.toMillis() + " ms");
        });
    }

    @Test
    void aMemberThatRefusesOnlyOneOtherIsNeverDeclaredDead() {
        Seeds.check(sim -> {
            SimNode a = sim.start();
            SimNode b = sim.start();
            SimNode c = sim.start();
            sim.awaitMembers(3, a, b, c);
            List<MemberRecord> heard = listen(a, b, c);

            sim.network().refuse(a.host(), c.host());
            sim.runFor(Duration.ofMinutes(1));

            assertTrue(heard.stream().noneMatch(r -> !r.state().counted()), "nobody was removed: " + heard);
            sim.awaitMembers(3, a, b, c);
        });
    }

    /** The old address goes on refusing connections: that says nothing about the process at the new one. */
    @Test
    void aMemberRestartedAtAnotherAddressIsNotTakenForTheDeadOne() {
        Seeds.check(sim -> {
            SimNode a = sim.start();
            SimNode b = sim.start();
            SimNode c = sim.start();
            sim.awaitMembers(3, a, b, c);
            a.run("traffic", () -> {
                for (int i = 0; ; i++) {
                    try {
                        a.map("m").set("k" + i % 100, i);
                    } catch (RuntimeException expected) {
                        // its owner has just crashed
                    }
                    a.sleep(Duration.ofMillis(10));
                }
            });
            sim.runFor(Duration.ofSeconds(1));
            List<MemberRecord> heard = listen(a, b);

            c.crash();
            sim.runFor(Duration.ofMillis(sim.seed() % 1000));
            SimNode moved = sim.startElsewhere(c.host());
            sim.runFor(Duration.ofSeconds(20));

            sim.awaitMembers(3, a, b, moved);
            String uuid = moved.member().uuid();
            long generation = moved.membership().generation(uuid);
            assertTrue(
                    heard.stream()
                            .noneMatch(r -> r.uuid().equals(uuid)
                                    && r.generation() >= generation
                                    && !r.state().counted()),
                    "the new process was never removed: " + heard);
        });
    }

    @Test
    void aProcessRestartedAtOnceIsNotTakenForTheDeadOne() {
        Seeds.check(sim -> {
            SimNode a = sim.start();
            SimNode b = sim.start();
            SimNode c = sim.start();
            sim.awaitMembers(3, a, b, c);
            List<MemberRecord> heard = listen(a, b);

            c.crash();
            sim.runFor(Duration.ofMillis(sim.seed() % 1000));
            SimNode again = sim.start(c.host());
            sim.awaitMembers(3, a, b, again);
            sim.runFor(Duration.ofSeconds(20));

            sim.awaitMembers(3, a, b, again);
            String uuid = again.member().uuid();
            long generation = again.membership().generation(uuid);
            assertTrue(
                    heard.stream()
                            .noneMatch(r -> r.uuid().equals(uuid)
                                    && r.generation() >= generation
                                    && !r.state().counted()),
                    "the new process was never removed: " + heard);
        });
    }

    @Test
    void gossipAloneSpreadsARefutationToTenNodes() {
        Seeds.check(setup -> setup.nodes(node -> node.syncInterval(Duration.ofHours(1))), sim -> {
            List<SimNode> nodes = sim.startTogether(10);
            sim.awaitMembers(10, nodes.toArray(SimNode[]::new));
            SimNode paused = nodes.getLast();
            List<SimNode> others = nodes.subList(0, 9);

            paused.pause();
            sim.await(
                    "someone suspects it",
                    () -> others.stream()
                            .anyMatch(n -> recordsOf(paused.member().uuid(), n).stream()
                                    .anyMatch(r -> r.state() == MemberState.SUSPECT)),
                    Duration.ofSeconds(10));
            paused.resume();

            Duration resumedAt = sim.scheduler().elapsed();
            String uuid = paused.member().uuid();
            sim.await(
                    "every node knows the refutation",
                    () -> recordsOf(uuid, others.toArray(SimNode[]::new)).stream()
                            .allMatch(r -> r.state() == MemberState.ALIVE && r.incarnation() >= 1),
                    Duration.ofSeconds(60));
            Duration took = sim.scheduler().elapsed().minus(resumedAt);
            worstSpread.accumulateAndGet(took.toMillis(), Math::max);
            assertTrue(took.compareTo(SPREAD_BOUND) <= 0, "spread in " + took.toMillis() + " ms");
            sim.awaitMembers(10, nodes.toArray(SimNode[]::new));
        });
    }

    // --- helpers ------------------------------------------------------------------------------

    /** Records every member change the given nodes hear from now on. */
    private static List<MemberRecord> listen(SimNode... nodes) {
        List<MemberRecord> heard = new ArrayList<>();
        for (SimNode n : nodes) {
            n.membership().addListener(new MembershipListener() {
                @Override
                public void memberChanged(MemberRecord record) {
                    heard.add(record);
                }
            });
        }
        return heard;
    }

    /** What each of {@code nodes} holds about {@code uuid}. */
    private static List<MemberRecord> recordsOf(String uuid, SimNode... nodes) {
        List<MemberRecord> records = new ArrayList<>();
        for (SimNode n : nodes) {
            n.membership().records().stream().filter(r -> r.uuid().equals(uuid)).forEach(records::add);
        }
        return records;
    }

    private static Predicate<MemberRecord> about(String uuid, MemberState state) {
        return r -> r.uuid().equals(uuid) && r.state() == state;
    }
}
