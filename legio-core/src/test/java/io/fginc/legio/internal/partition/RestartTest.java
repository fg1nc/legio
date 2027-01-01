package io.fginc.legio.internal.partition;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.Member;
import io.fginc.legio.internal.cluster.ClusterView;
import io.fginc.legio.internal.cluster.MemberRecord;
import io.fginc.legio.internal.cluster.MemberState;
import io.fginc.legio.internal.cluster.PersistenceAttribute;
import io.fginc.legio.internal.store.InMemoryPartitionStore;
import io.fginc.legio.sim.SimDisk;
import io.fginc.legio.spi.MapJournal;
import io.fginc.legio.spi.PersistenceProvider;
import io.fginc.legio.spi.Versioned;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.SplittableRandom;
import org.junit.jupiter.api.Test;

class RestartTest {

    private static final int PARTITIONS = 12;
    private static final Duration TTL = Duration.ofMinutes(10);
    private static final Duration TIMEOUT = Duration.ofMinutes(5);
    private static final long HOUR = 3_600_000;

    private final Member a = new Member("a", "h1", 5701, false);
    private final Member b = new Member("b", "h2", 5701, false);
    private final Member c = new Member("c", "h3", 5701, false);
    private final long[] now = {10 * HOUR};
    private final SimDisk disk = new SimDisk();

    private MapJournal journal(Member member) throws IOException {
        MapJournal store = PersistenceProvider.load()
                .openJournal(
                        new InMemoryPartitionStore(PARTITIONS),
                        disk,
                        new MapJournal.Settings(Path.of("/data/" + member.uuid()), MapJournal.Sync.ALWAYS, 1 << 20),
                        PARTITIONS,
                        map -> map.equals("orders"),
                        Runnable::run,
                        () -> now[0]);
        store.recover();
        return store;
    }

    private Restart restart(Member self, MapJournal journal, long lastAlive, boolean hasData) {
        return new Restart(
                journal,
                map -> map.equals("orders"),
                self,
                PARTITIONS,
                1,
                TTL,
                TIMEOUT,
                lastAlive,
                hasData,
                () -> now[0]);
    }

    private static MemberRecord record(Member m, PersistenceAttribute.State state) {
        return new MemberRecord(
                m, 1, 1, MemberState.ALIVE, Map.of(PersistenceAttribute.KEY, PersistenceAttribute.encode(state)));
    }

    /** A journal whose baseline is {@code members}, written by a running restart. */
    private MapJournal withBaseline(Member self, List<Member> members) throws IOException {
        MapJournal journal = journal(self);
        Restart first = restart(self, journal, 0, false);
        first.evaluate(new ClusterView(List.of(self)));
        first.placed(members, Map.of());
        journal.close();
        return journal(self);
    }

    @Test
    void aMalformedIdentityDoesNotDiscardOtherBaselineMembers() {
        var valid = new Restart.Entry(new Member("pod-0", "fe80::1%en0", 5701, false), null);
        var lines = Restart.lines(List.of(valid));
        lines.add("invalid id\thost\t5701\t\t\t");
        lines.add("pod-1\thost\033\t5701\t\t\t");
        assertEquals(List.of(valid), Restart.parse(lines));
    }

    @Test
    void aMemberWithoutBaselineServesAtOnce() throws IOException {
        Restart r = restart(a, journal(a), 0, false);
        assertTrue(r.evaluate(new ClusterView(List.of(a))));
        assertFalse(r.recovering());
        assertTrue(r.open());
        assertTrue(r.allows("orders", 3));
    }

    @Test
    void aPowerLossBeforeTheFirstPeriodicMarkKeepsAcknowledgedWrites() throws IOException {
        var view = new ClusterView(List.of(a));
        var journal = journal(a);
        Restart first = restart(a, journal, 0, false);
        first.evaluate(view);
        first.placed(List.of(a), Map.of());
        byte[] key = {1};
        var order = new Versioned(new byte[] {42}, 5, "w");
        journal.put(0, "orders", key, order);

        // Power cut without closing the node or running a periodic task.
        disk.powerLoss(new SplittableRandom(1));
        try (var recovered = journal(a)) {
            long alive = recovered.lastAlive();
            now[0] += HOUR;
            Restart next = restart(a, recovered, alive, true);
            next.evaluate(view);
            assertTrue(next.allows("orders", 0));
            assertNotNull(recovered.get(0, "orders", key), "acknowledged order survives an early crash");
            assertEquals(42, recovered.get(0, "orders", key).value()[0]);
            assertEquals(now[0] - HOUR, alive);
        }
    }

    @Test
    void aClusterKilledSoonAfterItsFirstStartLosesNothing() throws IOException {
        Restart first = restart(a, journal(a), 0, false);
        first.evaluate(new ClusterView(List.of(a)));
        first.placed(List.of(a), Map.of());
        now[0] += 200;
        long founded = now[0]; // b and c start blank a moment after a, which places them
        first.placed(List.of(a, b, c), Map.of());

        // The three members die before the periodic mark of a.
        disk.powerLoss(new SplittableRandom(1));
        now[0] += 5_000;
        try (var recovered = journal(a)) {
            Restart next = restart(a, recovered, recovered.lastAlive(), true);
            var view = new ClusterView(List.of(a, b, c));
            for (Member m : List.of(b, c)) {
                next.recordChanged(
                        record(m, new PersistenceAttribute.Running(false, List.of(), founded, now[0], founded)));
            }
            next.evaluate(view);
            assertTrue(next.open());
            assertEquals(Set.of(), next.lost(), "b and c came back with their data");
        }
    }

    @Test
    void aFailedInitialMarkDoesNotAdvertiseARunningMember() throws IOException {
        try (var journal = journal(a)) {
            Restart first = restart(a, journal, 0, false);
            disk.failAfter(0);
            assertThrows(UncheckedIOException.class, () -> first.evaluate(new ClusterView(List.of(a))));
            assertTrue(first.recovering());
            assertFalse(first.open());
        }
    }

    @Test
    void theWholeClusterServesOnceEveryMemberRuns() throws IOException {
        MapJournal journal = withBaseline(a, List.of(a, b, c));
        journal.put(0, "orders", new byte[] {1}, new Versioned(new byte[] {1}, 5, "w"));
        journal.markAlive(now[0] - HOUR);
        long before = journal.lastAlive();
        Restart r = restart(a, journal, before, true);
        now[0] += 1_000;
        assertFalse(r.evaluate(new ClusterView(List.of(a, b))), "waits for c");
        assertTrue(r.recovering());
        assertEquals(before, journal.lastAlive(), "a recovering member must not refresh its old copies");
        assertFalse(r.allows("orders", 0));
        assertTrue(r.allows("scratch", 0), "other maps are not held back");

        r.recordChanged(record(b, new PersistenceAttribute.Recovering(now[0] - HOUR)));
        r.recordChanged(record(c, new PersistenceAttribute.Recovering(now[0] - HOUR)));
        assertTrue(r.evaluate(new ClusterView(List.of(a, b, c))), "every member is back: it runs");
        assertFalse(r.recovering());
        assertFalse(r.open(), "until the others run too");
        assertEquals(1, journal.get(0, "orders", new byte[] {1}).value().length, "down an hour, kept");

        r.recordChanged(record(b, new PersistenceAttribute.Running(false, List.of(), now[0] - HOUR, now[0], 0)));
        r.recordChanged(record(c, new PersistenceAttribute.Running(false, List.of(), now[0] - HOUR, now[0], 0)));
        assertTrue(r.evaluate(new ClusterView(List.of(a, b, c))));
        assertTrue(r.open());
        assertTrue(r.holdsTombstones("orders"), "removal markers stay while the copies settle");
        assertFalse(r.holdsTombstones("scratch"));
        now[0] += TTL.toMillis();
        assertFalse(r.holdsTombstones("orders"));
    }

    @Test
    void aMemberFarBehindTheOthersDiscardsItsCopies() throws IOException {
        MapJournal journal = withBaseline(a, List.of(a, b));
        journal.put(0, "orders", new byte[] {1}, new Versioned(new byte[] {1}, 5, "w"));
        Restart r = restart(a, journal, now[0] - 2 * HOUR, true);
        r.recordChanged(record(b, new PersistenceAttribute.Recovering(now[0] - HOUR)));
        r.evaluate(new ClusterView(List.of(a, b)));
        assertEquals(null, journal.get(0, "orders", new byte[] {1}));
    }

    /**
     * The others restarted first and already wait for each other (running, not serving): this
     * member, last alive two hours before them, discards its copies all the same.
     */
    @Test
    void aMemberFarBehindDiscardsItsCopiesWhenTheOthersAlreadyWait() throws IOException {
        MapJournal journal = withBaseline(a, List.of(a, b, c));
        journal.put(0, "orders", new byte[] {1}, new Versioned(new byte[] {1}, 5, "w"));
        Restart r = restart(a, journal, now[0] - 2 * HOUR, true);
        r.recordChanged(record(b, new PersistenceAttribute.Running(false, List.of(), now[0] - 60_000, now[0], 0)));
        r.recordChanged(record(c, new PersistenceAttribute.Running(false, List.of(), now[0] - 60_000, now[0], 0)));
        r.evaluate(new ClusterView(List.of(a, b, c)));
        assertFalse(r.recovering());
        assertEquals(null, journal.get(0, "orders", new byte[] {1}));
    }

    @Test
    void aRelayedServingRecordCannotOpenEvenACompleteView() throws IOException {
        try (var journal = withBaseline(a, List.of(a, b, c))) {
            journal.markAlive(now[0] - HOUR);
            journal.put(0, "orders", new byte[] {1}, new Versioned(new byte[] {42}, 5, "w"));
            Restart r = restart(a, journal, journal.lastAlive(), true);
            var view = new ClusterView(List.of(a, b, c));
            var old = new PersistenceAttribute.Running(true, List.of(), 0, now[0] - HOUR, 0);
            r.recordChanged(record(b, old));
            r.recordChanged(record(c, old));
            assertFalse(r.evaluate(view));
            assertTrue(r.recovering());
            assertFalse(r.allows("orders", 0));
            assertEquals(now[0] - HOUR, journal.lastAlive());
            assertNotNull(journal.get(0, "orders", new byte[] {1}));
            // Only c replied, and it is recovering. Its list included b's old serving record.
            var recovering = record(c, new PersistenceAttribute.Recovering(now[0] - HOUR));
            r.recordChanged(recovering);
            assertFalse(r.evaluate(view, recovering));
            assertTrue(r.recovering());
            assertFalse(r.open());
        }
    }

    @Test
    void aDirectResponseCanRejoinAWorkingClusterBeforeTheFirstView() throws IOException {
        try (var journal = withBaseline(a, List.of(a, b, c))) {
            Restart r = restart(a, journal, 0, false);
            var live = record(b, new PersistenceAttribute.Running(true, List.of(), 0, now[0], 0));
            r.recordChanged(live);
            assertFalse(r.evaluate(ClusterView.EMPTY));
            assertTrue(r.evaluate(ClusterView.EMPTY, live));
            assertTrue(r.open());
            assertTrue(r.lost().isEmpty());
        }
    }

    @Test
    void aRecentlyStartedResponderDoesNotHideAnOlderMembersTombstoneHorizon() throws IOException {
        try (var journal = withBaseline(a, List.of(a, b, c))) {
            journal.put(0, "orders", new byte[] {1}, new Versioned(new byte[] {42}, 5, "w"));
            Restart r = restart(a, journal, now[0] - HOUR, true);
            var recent = record(b, new PersistenceAttribute.Running(true, List.of(), 0, now[0] - 1000, 0));
            r.recordChanged(recent);
            r.recordChanged(record(c, new PersistenceAttribute.Running(true, List.of(), 0, now[0] - HOUR, 0)));
            assertTrue(r.evaluate(new ClusterView(List.of(a, b, c)), recent));
            assertEquals(null, journal.get(0, "orders", new byte[] {1}));
        }
    }

    @Test
    void aLateMemberKeepsItsCopiesOnlyWithinTheTombstoneTtl() throws IOException {
        MapJournal journal = withBaseline(a, List.of(a, b));
        journal.put(0, "orders", new byte[] {1}, new Versioned(new byte[] {1}, 5, "w"));
        // b restarted with a a minute ago, after both were down an hour: a was not missed
        Restart r = restart(a, journal, now[0] - HOUR, true);
        MemberRecord live =
                record(b, new PersistenceAttribute.Running(true, List.of(), now[0] - HOUR, now[0] - 60_000, 0));
        r.recordChanged(live);
        assertFalse(r.evaluate(new ClusterView(List.of(a, b))), "gossip alone does not confirm the peer");
        assertTrue(r.evaluate(new ClusterView(List.of(a, b)), live));
        assertTrue(r.open());
        assertEquals(1, journal.get(0, "orders", new byte[] {1}).value().length);

        MapJournal other = withBaseline(c, List.of(c, b));
        other.put(0, "orders", new byte[] {1}, new Versioned(new byte[] {1}, 5, "w"));
        // b has been serving for an hour without c
        Restart late = restart(c, other, now[0] - HOUR, true);
        MemberRecord earlier = record(b, new PersistenceAttribute.Running(true, List.of(), 0, now[0] - HOUR, 0));
        late.recordChanged(earlier);
        late.evaluate(new ClusterView(List.of(c, b)), earlier);
        assertEquals(null, other.get(0, "orders", new byte[] {1}));
    }

    /** A member ran an hour with b and c, then came back an hour later, rejecting its copies: what is left of them. */
    private List<Path> setAsideAfterAnHour(MapJournal journal, Member confirmed, PersistenceAttribute.State... peers)
            throws IOException {
        journal.put(0, "orders", new byte[] {1}, new Versioned(new byte[] {42}, 5, "w"));
        Restart r = restart(a, journal, now[0] - HOUR, true);
        List<Member> others = List.of(b, c);
        for (int i = 0; i < peers.length; i++) {
            r.recordChanged(record(others.get(i), peers[i]));
        }
        r.evaluate(new ClusterView(List.of(a, b, c)), record(confirmed, peers[others.indexOf(confirmed)]));
        assertTrue(r.open());
        assertEquals(null, journal.get(0, "orders", new byte[] {1}), "never served");
        return disk.list(journal.directory().resolve("set-aside"));
    }

    private PersistenceAttribute.Running servingSince(long lastAlive, long since) {
        return new PersistenceAttribute.Running(true, List.of(), lastAlive, since, 0);
    }

    @Test
    void rejectedCopiesAreDeletedWhenTheOthersNeverStopped() throws IOException {
        try (var journal = withBaseline(a, List.of(a, b, c))) {
            long before = now[0] - 2 * HOUR;
            assertEquals(List.of(), setAsideAfterAnHour(journal, b, servingSince(0, before), servingSince(0, before)));
        }
    }

    @Test
    void rejectedCopiesAreSetAsideWhenAnotherHolderStoppedToo() throws IOException {
        try (var journal = withBaseline(a, List.of(a, b, c))) {
            // c restarted: its dates do not tell whether it held what a and it alone had
            List<Path> aside = setAsideAfterAnHour(
                    journal, b, servingSince(0, now[0] - 2 * HOUR), servingSince(now[0] - 60_000, now[0] - 30_000));
            assertEquals(1, aside.size());
        }
    }

    @Test
    void rejectedCopiesAreSetAsideWhenThisMemberRanWithoutTheOnesThatServe() throws IOException {
        try (var journal = withBaseline(a, List.of(a))) {
            // b and c served all along on the other side of a network cut, or joined since
            long before = now[0] - 2 * HOUR;
            List<Path> aside = setAsideAfterAnHour(journal, b, servingSince(0, before), servingSince(0, before));
            assertEquals(1, aside.size());
            try (var kept = PersistenceProvider.load()
                    .openJournal(
                            new InMemoryPartitionStore(PARTITIONS),
                            disk,
                            new MapJournal.Settings(aside.getFirst(), MapJournal.Sync.ALWAYS, 1 << 20),
                            PARTITIONS,
                            map -> map.equals("orders"),
                            Runnable::run,
                            () -> now[0])) {
                kept.recover();
                assertEquals(42, kept.get(0, "orders", new byte[] {1}).value()[0]);
                assertEquals(List.of(), kept.readBaseline(), "a member started on it alone waits for nobody");
            }
        }
    }

    @Test
    void aMemberWithDataDoesNotJoinABlankMemberThatJustStarted() throws IOException {
        MapJournal journal = withBaseline(a, List.of(a, b, c));
        journal.put(0, "orders", new byte[] {1}, new Versioned(new byte[] {1}, 5, "w"));
        now[0] += HOUR;
        Restart r = restart(a, journal, now[0] - HOUR, true);
        long founded = now[0] - 1_000;
        MemberRecord blank = record(b, new PersistenceAttribute.Running(true, List.of(), 0, founded, founded));
        r.recordChanged(blank);
        assertFalse(r.evaluate(new ClusterView(List.of(a, b)), blank));
        assertTrue(r.recovering(), "waits for c, which may hold the only copy of some partitions");

        // The same maps, served for longer than the others may take to come back.
        long earlier = now[0] - TIMEOUT.toMillis();
        MemberRecord settled = record(b, new PersistenceAttribute.Running(true, List.of(), 0, earlier, earlier));
        r.recordChanged(settled);
        assertTrue(r.evaluate(new ClusterView(List.of(a, b)), settled));
        assertTrue(r.open());
    }

    @Test
    void aBlankMemberStopsServingWhileOthersRecoverTheirData() throws IOException {
        Restart r = restart(b, journal(b), 0, false);
        r.evaluate(new ClusterView(List.of(b)));
        assertTrue(r.open());
        ClusterView view = new ClusterView(List.of(a, b));
        r.recordChanged(record(a, new PersistenceAttribute.Recovering(now[0] - HOUR)));
        assertTrue(r.evaluate(view));
        assertFalse(r.allows("orders", 0));
        assertTrue(r.allows("scratch", 0), "other maps are not held back");
        r.recordChanged(record(a, new PersistenceAttribute.Running(false, List.of(), now[0] - HOUR, now[0], 0)));
        assertFalse(r.evaluate(view), "a runs, but waits for another member");
        assertFalse(r.open());

        MemberRecord serving = record(a, new PersistenceAttribute.Running(true, List.of(), now[0] - HOUR, now[0], 0));
        r.recordChanged(serving);
        assertTrue(r.evaluate(view, serving));
        assertTrue(r.open());
        // From now on it serves the maps of a disk: a restart of a member does not close them.
        r.recordChanged(record(c, new PersistenceAttribute.Recovering(now[0] - HOUR)));
        assertFalse(r.evaluate(view));
        assertTrue(r.open());
    }

    @Test
    void aBlankMemberServesAgainWhenTheOthersDisappear() throws IOException {
        Restart r = restart(b, journal(b), 0, false);
        r.evaluate(new ClusterView(List.of(b)));
        var recovering = new PersistenceAttribute.Recovering(now[0] - HOUR);
        r.recordChanged(record(a, recovering));
        r.evaluate(new ClusterView(List.of(a, b)));
        assertFalse(r.open());
        r.recordChanged(new MemberRecord(
                a, 1, 2, MemberState.DEAD, Map.of(PersistenceAttribute.KEY, PersistenceAttribute.encode(recovering))));
        assertTrue(r.evaluate(new ClusterView(List.of(b))));
        assertTrue(r.open());
    }

    @Test
    void afterTheTimeoutTheLostPartitionsWaitForAnOperator() throws IOException {
        MapJournal journal = withBaseline(a, List.of(a, b, c));
        Restart r = restart(a, journal, now[0] - 1_000, false);
        r.evaluate(new ClusterView(List.of(a)));
        assertTrue(r.recovering());
        now[0] += TIMEOUT.toMillis();
        assertTrue(r.evaluate(new ClusterView(List.of(a))));
        assertTrue(r.open());
        PartitionTable baseline = PartitionTable.of(List.of(a, b, c), PARTITIONS, 1);
        int lost = 0;
        for (int p = 0; p < PARTITIONS; p++) {
            boolean onA = baseline.isReplica(p, "a");
            assertEquals(!onA, r.lost().contains(p), "partition " + p);
            assertEquals(onA, r.allows("orders", p));
            lost += onA ? 0 : 1;
        }
        assertTrue(lost > 0);
        assertTrue(r.state() instanceof PersistenceAttribute.Running running
                && !running.losses().isEmpty());

        r.recordChanged(
                new MemberRecord(a, 1, 2, MemberState.ALIVE, Map.of(PersistenceAttribute.ACCEPT_KEY, r.detections())));
        assertTrue(r.evaluate(new ClusterView(List.of(a))));
        assertTrue(r.lost().isEmpty());
        assertTrue(r.allows("orders", 0) && r.allows("orders", PARTITIONS - 1));
    }
}
