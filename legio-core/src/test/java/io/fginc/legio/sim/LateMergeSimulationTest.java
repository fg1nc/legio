package io.fginc.legio.sim;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.LegioConfig;
import io.fginc.legio.LegioMap;
import io.fginc.legio.Redundancy;
import io.fginc.legio.internal.cluster.ClusterMessages.SyncResponse;
import io.fginc.legio.internal.cluster.MemberRecord;
import io.fginc.legio.internal.partition.PartitionMessages.Pull;
import io.fginc.legio.internal.store.InMemoryPartitionStore;
import io.fginc.legio.spi.Expiry;
import io.fginc.legio.spi.PartitionStore;
import io.fginc.legio.spi.Versioned;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Set;
import java.util.stream.IntStream;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;

/**
 * Clusters that formed apart and meet: a member whose seeds did not answer starts alone, then finds
 * the others, or members that served without one which never noticed. What each side holds stays
 * readable. Over many seeds ({@link Seeds}).
 */
class LateMergeSimulationTest {
    private static final int KEYS = 200;

    /** By turns, the member comes back with the identity it had, which the other one knows, or with a new one. */
    @Test
    void aMemberStartedAloneServesTheEntriesOfTheClusterItMeets() {
        Seeds.check(sim -> {
            SimNode first = sim.start();
            SimNode other = sim.start();
            sim.awaitMembers(2, first, other);
            write(first, 0, KEYS, "v");
            SimulatedClusterTest.awaitRedundancy(sim, other, Redundancy.SAFE);
            first.shutdown();
            sim.awaitMembers(1, other);

            sim.partition(List.of(first), List.of(other));
            SimNode alone = sim.seed() % 2 == 0 ? sim.start(first.host()) : sim.startAnew(first.host());
            sim.awaitMembers(1, alone);
            sim.heal();
            sim.awaitMembers(2, alone, other);

            assertReads(alone, 0, KEYS, "v"); // at once: a read waits for the copies, it does not miss
            assertReads(other, 0, KEYS, "v");
            SimulatedClusterTest.awaitRedundancy(sim, alone, Redundancy.SAFE);
            other.crash();
            sim.awaitMembers(1, alone);
            assertReads(alone, 0, KEYS, "v");
        });
    }

    /** Safe means that either member may be lost: the backups took the entries of the other side too. */
    @Test
    void theCopiesOfBothSidesAreWholeOnceSafe() {
        Seeds.check(sim -> {
            SimNode a = sim.start();
            write(a, 0, KEYS, "a");
            String host = "node-2";
            sim.network().partition(List.of(a.host()), List.of(host));
            SimNode b = sim.start(host);
            sim.awaitMembers(1, a, b);
            write(b, KEYS, 2 * KEYS, "b");
            sim.heal();
            sim.awaitMembers(2, a, b);
            assertReads(a, 0, KEYS, "a");
            assertReads(b, KEYS, 2 * KEYS, "b");

            SimulatedClusterTest.awaitRedundancy(sim, a, Redundancy.SAFE);
            SimNode lost = sim.seed() % 2 == 0 ? a : b;
            SimNode kept = lost == a ? b : a;
            lost.crash();
            sim.awaitMembers(1, kept);
            assertReads(kept, 0, KEYS, "a");
            assertReads(kept, KEYS, 2 * KEYS, "b");
        });
    }

    @Test
    void twoClustersOfTwoKeepTheEntriesOfBoth() {
        Seeds.check(sim -> {
            List<String> here = List.of("left-1", "left-2");
            List<String> there = List.of("right-1", "right-2");
            sim.network().partition(here, there);
            SimNode[] left = here.stream().map(sim::start).toArray(SimNode[]::new);
            SimNode[] right = there.stream().map(sim::start).toArray(SimNode[]::new);
            sim.awaitMembers(2, left);
            sim.awaitMembers(2, right);
            write(left[0], 0, KEYS, "left");
            write(right[0], KEYS, 2 * KEYS, "right");
            sim.heal();
            SimNode[] all = {left[0], left[1], right[0], right[1]};
            sim.awaitMembers(4, all);
            SimulatedClusterTest.awaitRedundancy(sim, left[0], Redundancy.SAFE);
            for (SimNode n : all) {
                assertReads(n, 0, KEYS, "left");
                assertReads(n, KEYS, 2 * KEYS, "right");
            }
        });
    }

    /**
     * Sides of several members, whose views grow by steps: as soon as every member counts all the others, a
     * read waits for the copies of the other side, wherever they are, and never misses them.
     */
    @Test
    void sidesOfSeveralMembersReadTheEntriesOfBothAtOnce() {
        for (int backups = 1; backups <= 2; backups++) {
            int count = backups;
            Seeds.check(b -> b.nodes(c -> c.backupCount(count)), sim -> {
                List<String> here = List.of("left-1", "left-2");
                List<String> there = List.of("right-1", "right-2", "right-3");
                sim.network().partition(here, there);
                SimNode[] left = here.stream().map(sim::start).toArray(SimNode[]::new);
                sim.awaitMembers(2, left);
                SimNode[] right = there.stream().map(sim::start).toArray(SimNode[]::new);
                sim.awaitMembers(3, right);
                write(left[0], 0, KEYS, "left");
                write(right[0], KEYS, 2 * KEYS, "right");
                if (sim.seed() % 2 == 0) sim.runFor(Duration.ofSeconds(8)); // the news of each side is old
                sim.heal();
                SimNode[] all = {left[0], left[1], right[0], right[1], right[2]};
                sim.awaitMembers(5, all);
                for (SimNode n : all) {
                    assertReads(n, 0, KEYS, "left");
                    assertReads(n, KEYS, 2 * KEYS, "right");
                }
                SimulatedClusterTest.awaitRedundancy(sim, left[0], Redundancy.SAFE);
                SimNode lost = all[(int) (sim.seed() % 5)];
                lost.crash();
                for (SimNode n : others(all, lost)) {
                    sim.awaitMembers(4, n);
                    assertReads(n, 0, KEYS, "left");
                    assertReads(n, KEYS, 2 * KEYS, "right");
                }
            });
        }
    }

    /** Three members that each started alone meet. */
    @Test
    void threeMembersStartedAloneReadEverythingAtOnce() {
        Seeds.check(sim -> {
            sim.network().partition(List.of("one"), List.of("two", "three"));
            sim.network().partition(List.of("two"), List.of("three"));
            SimNode[] all = {sim.start("one"), sim.start("two"), sim.start("three")};
            for (int i = 0; i < 3; i++) write(all[i], i * KEYS, (i + 1) * KEYS, "v");
            sim.heal();
            sim.awaitMembers(3, all);
            for (SimNode n : all) assertReads(n, 0, 3 * KEYS, "v");
        });
    }

    /**
     * A member crashes, restarts with its identity while no address answers, serves alone, and finds the
     * others before they declared it dead: their view never changes. What it wrote is read by every
     * member, and once safe, it may stop again at once, as any other.
     */
    @Test
    void whatAMemberRestartedAloneWritesIsKept() {
        for (int members : new int[] {2, 3, 5}) {
            Seeds.check(sim -> {
                SimNode[] all = startAll(sim, members);
                SimNode alone = restartAlone(sim, all, (int) (sim.seed() % members));
                write(alone, KEYS, 2 * KEYS, "w");
                write(alone, 0, 40, "x"); // later than the values of the others
                delete(alone, KEYS, KEYS + 40);
                sim.runFor(Duration.ofMillis(200)); // the clock of the writes moves on
                int rewritten = writeWithout(all, alone);
                sim.heal();
                awaitKnown(sim, all, alone);
                for (SimNode n : all) assertSettled(n, rewritten);

                SimulatedClusterTest.awaitRedundancy(sim, all[(int) (sim.seed() % members)], Redundancy.SAFE);
                SimNode lost = sim.seed() % 2 == 0 ? alone : all[(int) (sim.seed() / 2 % members)];
                lost.crash();
                SimNode[] left = others(all, lost);
                sim.awaitMembers(members - 1, left);
                for (SimNode n : left) assertSettled(n, rewritten);
            });
        }
    }

    /** The members keep writing while they find the restarted one: no acknowledged write is left on one copy. */
    @Test
    void writesWhileAMemberRestartedAloneComesBackAreKept() {
        for (int members : new int[] {2, 3}) {
            Seeds.check(sim -> {
                SimNode[] all = startAll(sim, members);
                SimNode alone = restartAlone(sim, all, (int) (sim.seed() % members));
                sim.heal();
                for (int i = 0; i < KEYS; i++) write(all[i % members], KEYS + i, KEYS + i + 1, "w");
                sim.awaitMembers(members, all);
                SimulatedClusterTest.awaitRedundancy(sim, alone, Redundancy.SAFE);
                SimNode lost = all[(int) (sim.seed() / members % members)];
                lost.crash();
                SimNode[] left = others(all, lost);
                sim.awaitMembers(members - 1, left);
                for (SimNode n : left) assertReads(n, KEYS, 2 * KEYS, "w");
            });
        }
    }

    /**
     * Members that restart among the others, one right after the other, hold nothing: each pulls its copies, the
     * others serve on and pull nothing.
     */
    @Test
    void aMemberThatRestartsAmongTheOthersCostsThemNoCopy() {
        for (int members : new int[] {3, 5}) {
            Seeds.check(sim -> {
                SimNode[] all = startAll(sim, members);
                for (SimNode n : all) awaitKnown(sim, all, n);
                sim.runFor(Duration.ofSeconds(20)); // their first meeting is over: no copy is pulled once more
                List<String> askers = new ArrayList<>();
                sim.network().dropRequests((from, bytes) -> {
                    if (ByteBuffer.wrap(bytes).getShort() == Pull.TYPE.id()) askers.add(from);
                    return false;
                });
                for (int i = 0; i < members; i++) {
                    all[i].crash();
                    all[i] = sim.start(all[i].host());
                    SimulatedClusterTest.awaitRedundancy(sim, all[i], Redundancy.SAFE);
                    if (i == members - 1) sim.runFor(Duration.ofSeconds(5));
                    assertEquals(Set.of(all[i].host()), Set.copyOf(askers));
                    askers.clear();
                }
                for (SimNode n : all) assertReads(n, 0, KEYS, "v");
            });
        }
    }

    /** The others heard of a member that joins, no answer reached it: they count it while it serves alone. */
    @Test
    void aJoinerWhoseAnswerWasLostKeepsWhatItWroteAlone() {
        Seeds.check(sim -> {
            SimNode[] all = Arrays.copyOf(startAll(sim, 2), 3);
            String host = "late";
            sim.network().dropAnswers(bytes -> {
                boolean joining = sim.network().connected(all[0].host(), host)
                        && ByteBuffer.wrap(bytes).getShort() == SyncResponse.TYPE.id();
                if (joining) sim.network().isolate(host);
                return joining;
            });
            SimNode late = all[2] = sim.start(host);
            sim.network().dropAnswers(null);
            sim.awaitMembers(1, late);
            write(late, KEYS, 2 * KEYS, "w");
            assertTrue(Stream.of(all).anyMatch(n -> n != late && n.members().size() == 3));
            sim.heal();
            awaitKnown(sim, all, late);
            for (SimNode n : all) {
                assertReads(n, 0, KEYS, "v");
                assertReads(n, KEYS, 2 * KEYS, "w");
            }
        });
    }

    /**
     * A member frozen for longer than the suspicion timeout counts the others all along, while they served
     * without it: it takes what they wrote before it serves again or counts as a copy.
     */
    @Test
    void aMemberFrozenUntilItIsDeclaredDeadTakesWhatTheOthersWrote() {
        for (int members : new int[] {2, 3}) {
            Seeds.check(sim -> {
                SimNode[] all = startAll(sim, members);
                SimNode frozen = all[(int) (sim.seed() % members)];
                SimNode[] others = others(all, frozen);
                frozen.pause();
                sim.awaitMembers(members - 1, others);
                write(others[0], KEYS, 2 * KEYS, "w");
                write(others[0], 0, 40, "x");
                delete(others[0], 40, 80);
                frozen.resume();
                sim.awaitMembers(members, all);
                sim.runFor(Duration.ofMillis(50)); // the others ask it for its copies
                for (SimNode n : all) assertWritten(n);

                SimulatedClusterTest.awaitRedundancy(sim, frozen, Redundancy.SAFE);
                others[0].crash();
                SimNode[] left = others(all, others[0]);
                sim.awaitMembers(members - 1, left);
                for (SimNode n : left) assertWritten(n);
            });
        }
    }

    /** A backup that knows a later epoch than its primary holds entries the primary may lack, even without any write. */
    @Test
    void theBackgroundComparisonHealsAPrimaryBehindItsBackup() {
        List<PartitionStore> stores = new ArrayList<>();
        Duration interval = Duration.ofSeconds(5);
        try (Simulation sim = Simulation.builder(12)
                .nodes(c -> settings(c, stores).antiEntropyInterval(interval))
                .build()) {
            List<SimNode> nodes = List.of(sim.start(), sim.start());
            sim.awaitMembers(2, nodes.toArray(SimNode[]::new));
            SimulatedClusterTest.awaitRedundancy(sim, nodes.getFirst(), Redundancy.SAFE);
            SimNode primary = nodes.stream()
                    .filter(n -> n.node().partitions().isPrimary(0))
                    .findFirst()
                    .orElseThrow();
            SimNode backup = nodes.get(1 - nodes.indexOf(primary));
            var copy = backup.node().partitions();
            byte[] key = backup.node().serializer().toBytes("k");
            byte[] value = backup.node().serializer().toBytes("v");
            assertTrue(copy.acceptsFrom(0, copy.epoch(0) + 5));
            stores.get(nodes.indexOf(backup))
                    .put(0, "m", key, new Versioned(value, 1, backup.member().uuid(), Expiry.NONE));

            sim.runFor(interval.multipliedBy(3));
            assertEquals("v", primary.<String, String>map("m").get("k"));
            assertEquals(copy.epoch(0), primary.node().partitions().epoch(0));
        }
    }

    private static LegioConfig.Builder settings(LegioConfig.Builder c, List<PartitionStore> stores) {
        return c.partitionCount(1).partitionStore(n -> {
            PartitionStore store = new InMemoryPartitionStore(n);
            stores.add(store);
            return store;
        });
    }

    /** Starts {@code count} members, which hold the first {@link #KEYS} keys and are safe. */
    private static SimNode[] startAll(Simulation sim, int count) {
        SimNode[] all = new SimNode[count];
        Arrays.setAll(all, i -> sim.start());
        sim.awaitMembers(count, all);
        write(all[0], 0, KEYS, "v");
        SimulatedClusterTest.awaitRedundancy(sim, all[1], Redundancy.SAFE);
        return all;
    }

    /** Crashes a member and starts it again, cut from the others, in {@code all}. */
    private static SimNode restartAlone(Simulation sim, SimNode[] all, int index) {
        SimNode crashed = all[index];
        crashed.crash();
        sim.partition(List.of(crashed), List.of(others(all, crashed)));
        SimNode alone = all[index] = sim.start(crashed.host());
        sim.awaitMembers(1, alone);
        return alone;
    }

    /**
     * Through the members that still count {@code alone}, writes again keys it wrote, in the partitions it
     * has no copy of: a write waits for every copy. How many keys it did.
     */
    private static int writeWithout(SimNode[] all, SimNode alone) {
        SimNode writer = others(all, alone)[0];
        assertEquals(all.length, writer.members().size());
        var partitions = writer.node().partitions();
        int count = 0;
        for (int i = KEYS + 40; i < KEYS + 80; i++) {
            int p = partitions.partitionOf(writer.node().serializer().toBytes("k" + i));
            if (!partitions.table().isReplica(p, alone.member().uuid())) {
                write(writer, i, i + 1, "y");
                count++;
            }
        }
        return count;
    }

    /** What every member reads in {@link #whatAMemberRestartedAloneWritesIsKept}: the latest write of each key. */
    private static void assertSettled(SimNode node, int rewritten) {
        assertReads(node, 0, 40, "x");
        assertReads(node, 40, KEYS, "v");
        assertDeleted(node, KEYS, KEYS + 40);
        LegioMap<String, String> map = node.map("m");
        assertEquals(
                rewritten,
                IntStream.range(KEYS + 40, KEYS + 80)
                        .filter(i -> ("y" + i).equals(map.get("k" + i)))
                        .count());
        assertEquals(
                40 - rewritten,
                IntStream.range(KEYS + 40, KEYS + 80)
                        .filter(i -> ("w" + i).equals(map.get("k" + i)))
                        .count());
        assertReads(node, KEYS + 80, 2 * KEYS, "w");
    }

    private static void assertWritten(SimNode node) {
        assertReads(node, 0, 40, "x");
        assertDeleted(node, 40, 80);
        assertReads(node, 80, KEYS, "v");
        assertReads(node, KEYS, 2 * KEYS, "w");
    }

    /** Waits until every member counts all of them, and knows the process {@code back} runs by now. */
    private static void awaitKnown(Simulation sim, SimNode[] all, SimNode back) {
        sim.awaitMembers(all.length, all);
        sim.await(
                "news of " + back,
                () -> Stream.of(all).allMatch(n -> record(n, back).equals(record(back, back))),
                Duration.ofSeconds(10));
    }

    private static MemberRecord record(SimNode on, SimNode of) {
        return on.membership().records().stream()
                .filter(r -> r.uuid().equals(of.member().uuid()))
                .findFirst()
                .orElseThrow();
    }

    private static SimNode[] others(SimNode[] all, SimNode one) {
        return Stream.of(all).filter(n -> n != one).toArray(SimNode[]::new);
    }

    private static void delete(SimNode node, int from, int to) {
        LegioMap<String, String> map = node.map("m");
        IntStream.range(from, to).forEach(i -> map.delete("k" + i));
    }

    private static void assertDeleted(SimNode node, int from, int to) {
        LegioMap<String, String> map = node.map("m");
        List<Integer> back = IntStream.range(from, to)
                .filter(i -> map.get("k" + i) != null)
                .boxed()
                .toList();
        assertEquals(List.of(), back, "deleted keys " + node + " reads");
    }

    private static void write(SimNode node, int from, int to, String value) {
        LegioMap<String, String> map = node.map("m");
        IntStream.range(from, to).forEach(i -> map.set("k" + i, value + i));
    }

    private static void assertReads(SimNode node, int from, int to, String value) {
        LegioMap<String, String> map = node.map("m");
        List<Integer> missing = IntStream.range(from, to)
                .filter(i -> !(value + i).equals(map.get("k" + i)))
                .boxed()
                .toList();
        assertEquals(List.of(), missing, "keys " + node + " does not read");
    }
}
