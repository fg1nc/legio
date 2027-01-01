package io.fginc.legio.sim;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.LegioMap;
import io.fginc.legio.Redundancy;
import io.fginc.legio.api.Consistency;
import io.fginc.legio.api.LegioException;
import io.fginc.legio.api.UnknownOutcomeException;
import io.fginc.legio.internal.data.DataMessages.Backup;
import io.fginc.legio.internal.data.Maps;
import io.fginc.legio.internal.partition.PartitionMessages.Pull;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.UnaryOperator;
import org.junit.jupiter.api.Test;

/**
 * Operations whose answer depends on the entry they find (putIfAbsent, conditional replace and
 * remove, merge, entry processors) run once, whatever the replicas do: a frozen backup only delays
 * the answer, and an answer lost on the way is reported as an unknown outcome, never repeated. Over
 * many seeds ({@link Seeds}), three members, one partition, one backup, the client on the member
 * that holds no copy.
 */
class MapRetrySimulationTest {

    private static final UnaryOperator<Simulation.Builder> ONE_PARTITION =
            b -> b.nodes(n -> n.partitionCount(1).backupCount(1));

    /** Three members; the client is the one that holds no copy of the single partition. */
    private static final class Cluster {
        final Simulation sim;
        final List<SimNode> nodes;
        final SimNode primary;
        final SimNode backup;
        final SimNode client;

        Cluster(Simulation sim) {
            this.sim = sim;
            nodes = List.of(sim.start(), sim.start(), sim.start());
            sim.awaitMembers(3, nodes.toArray(SimNode[]::new));
            SimulatedClusterTest.awaitRedundancy(sim, nodes.getFirst(), Redundancy.SAFE);
            var replicas = nodes.getFirst().node().partitions().table().replicas(0);
            primary = by(replicas.get(0).uuid());
            backup = by(replicas.get(1).uuid());
            client = nodes.stream()
                    .filter(n -> n != primary && n != backup)
                    .findFirst()
                    .orElseThrow();
        }

        private SimNode by(String uuid) {
            return nodes.stream()
                    .filter(n -> n.member().uuid().equals(uuid))
                    .findFirst()
                    .orElseThrow();
        }
    }

    @Test
    void putIfAbsentAnswersAbsentWhenABackupIsFrozen() {
        Seeds.check(ONE_PARTITION, sim -> {
            var c = new Cluster(sim);
            LegioMap<String, String> map = c.client.map("m");
            c.backup.pause(); // a long garbage collection on the backup; the primary is healthy
            String previous = map.putIfAbsent("lock", "mine");
            c.backup.resume();
            assertEquals("mine", map.get("lock"), "the value was stored");
            assertNull(previous, "putIfAbsent stored the value: it must answer null, not " + previous);
        });
    }

    @Test
    void mergeRunsOnceWhenABackupIsFrozen() {
        Seeds.check(ONE_PARTITION, sim -> {
            var c = new Cluster(sim);
            LegioMap<String, Integer> map = c.client.map("m");
            map.put("n", 10);
            c.backup.pause();
            Integer merged = map.merge("n", 1, Integer::sum);
            c.backup.resume();
            assertEquals(11, merged);
            assertEquals(11, map.get("n"));
        });
    }

    @Test
    void mergeOnAnAbsentKeyRunsOnceWhenABackupIsFrozen() {
        Seeds.check(ONE_PARTITION, sim -> {
            var c = new Cluster(sim);
            LegioMap<String, Integer> map = c.client.map("m");
            c.backup.pause();
            Integer merged = map.merge("n", 1, Integer::sum);
            c.backup.resume();
            assertEquals(1, merged);
            assertEquals(1, map.get("n"));
        });
    }

    @Test
    void conditionalReplaceAndRemoveAnswerWhatTheyDidWhenABackupIsFrozen() {
        Seeds.check(ONE_PARTITION, sim -> {
            var c = new Cluster(sim);
            LegioMap<String, String> map = c.client.map("m");
            map.put("a", "1");
            map.put("b", "1");
            map.put("c", "1");
            c.backup.pause();
            boolean replaced = map.replace("a", "1", "2");
            boolean removed = map.remove("b", "1");
            String removedValue = map.remove("c");
            c.backup.resume();
            assertEquals("2", map.get("a"));
            assertNull(map.get("b"));
            assertNull(map.get("c"));
            assertTrue(replaced, "replace(k, old, new) applied: it must answer true");
            assertTrue(removed, "remove(k, v) applied: it must answer true");
            assertEquals("1", removedValue, "remove(k) removed '1'");
        });
    }

    @Test
    void executeOnKeyRunsOnceWhenABackupIsFrozen() {
        Seeds.check(ONE_PARTITION, sim -> {
            var c = new Cluster(sim);
            LegioMap<String, Integer> map = c.client.map("m");
            map.put("n", 10);
            c.backup.pause();
            Integer result = map.executeOnKey("n", e -> {
                e.setValue(e.value() + 1);
                return e.value();
            });
            c.backup.resume();
            assertEquals(11, result);
            assertEquals(11, map.get("n"));
        });
    }

    /**
     * Without a consistency level, the primary waits for a frozen backup half of {@code callTimeout}
     * (5 s by default) at most, then answers; the backup gets the write once it runs again, and has
     * it when it becomes primary.
     */
    @Test
    void aFrozenBackupDelaysAWriteHalfTheCallTimeoutAtMostThenGetsIt() {
        Seeds.check(ONE_PARTITION, sim -> {
            var c = new Cluster(sim);
            LegioMap<String, String> map = c.client.map("m");
            c.backup.pause();
            Duration before = sim.scheduler().elapsed();
            assertNull(map.putIfAbsent("lock", "mine"));
            Duration took = sim.scheduler().elapsed().minus(before);
            c.backup.resume();
            assertTrue(took.compareTo(Duration.ofMillis(2_600)) < 0, "the write took " + took);
            sim.runFor(Duration.ofSeconds(8));
            c.primary.crash();
            sim.awaitMembers(2, c.client, c.backup);
            assertEquals("mine", map.get("lock"), "the backup, now primary, got the write");
        });
    }

    /**
     * The primary applies a merge and copies it to its backup, then the client loses it: its answer
     * never arrives, and the backup becomes primary. The client reports an unknown outcome rather
     * than run the merge again on the new primary: the counter moves by one.
     */
    @Test
    void mergeRunsOnceWhenThePrimaryChangesBeforeItsAnswerArrives() {
        Seeds.check(ONE_PARTITION, sim -> {
            var c = new Cluster(sim);
            LegioMap<String, Integer> map = c.client.map("m");
            map.put("n", 10);
            AtomicBoolean applied = new AtomicBoolean();
            sim.network().observeRequests(bytes -> {
                if (ByteBuffer.wrap(bytes).getShort() == Backup.TYPE.id() && applied.compareAndSet(false, true)) {
                    // the primary applied the write: its answer to the client is lost from now on
                    sim.partition(List.of(c.client), List.of(c.primary));
                    sim.scheduler()
                            .at(
                                    null,
                                    Duration.ofMillis(50),
                                    "isolate the primary",
                                    () -> sim.network().isolate(c.primary.host()));
                }
            });
            Integer merged = null;
            LegioException unknown = null;
            try {
                merged = map.merge("n", 1, Integer::sum);
            } catch (LegioException e) {
                unknown = e;
            }
            sim.network().observeRequests(bytes -> {});
            assertTrue(applied.get(), "the merge reached the primary");
            sim.awaitMembers(2, c.client, c.backup);
            SimulatedClusterTest.awaitRedundancy(sim, c.client, Redundancy.SAFE);
            assertEquals(11, map.get("n"), "one merge(+1) on 10; answered " + (unknown == null ? merged : unknown));
            if (unknown == null) {
                assertEquals(11, merged);
            } else {
                assertTrue(unknown.getMessage().contains("Unknown outcome"), unknown.getMessage());
            }
        });
    }

    /** A request that never left the client is sent again: a crashed primary is replaced, not reported. */
    @Test
    void putIfAbsentWaitsForTheNewPrimaryWhenThePrimaryCrashedBeforeTheCall() {
        Seeds.check(ONE_PARTITION, sim -> {
            var c = new Cluster(sim);
            LegioMap<String, String> map = c.client.map("m");
            c.primary.crash();
            assertNull(map.putIfAbsent("lock", "mine"));
            assertEquals("mine", map.get("lock"));
        });
    }

    /** The same for a batch: no connection opened, so no key ran. */
    @Test
    void executeOnKeysWaitsForTheNewPrimaryWhenThePrimaryCrashedBeforeTheCall() {
        Seeds.check(ONE_PARTITION, sim -> {
            var c = new Cluster(sim);
            LegioMap<String, Integer> map = c.client.map("m");
            map.put("a", 1);
            map.put("b", 1);
            c.primary.crash();
            map.executeOnKeys(Set.of("a", "b"), entry -> {
                entry.setValue(entry.value() + 1);
                return null;
            });
            assertEquals(List.of(2, 2), List.of(map.get("a"), map.get("b")));
        });
    }

    /**
     * A member that just joined leaves before it pulled its partitions: a merge that waits there for
     * the end of the pull goes to the next owner, before its caller gives up. With 64 partitions, the
     * member that joins is the primary of some keys whatever the seed.
     */
    @Test
    void mergeWaitingForAPullGoesToTheNextOwnerWhenItsMemberLeaves() {
        Seeds.check(b -> b.nodes(n -> n.partitionCount(64).backupCount(1)), sim -> {
            SimNode client = sim.start();
            SimNode other = sim.start();
            sim.awaitMembers(2, client, other);
            SimulatedClusterTest.awaitRedundancy(sim, client, Redundancy.SAFE);
            LegioMap<String, Integer> map = client.map("m");
            for (int k = 0; k < 100; k++) map.put("k" + k, 10);
            Set<String> known = Set.of(client.host(), other.host());
            sim.network()
                    .dropRequests((from, bytes) ->
                            !known.contains(from) && ByteBuffer.wrap(bytes).getShort() == Pull.TYPE.id());
            SimNode leaver = sim.start();
            sim.awaitMembers(3, client, other, leaver);
            var partitions = client.node().partitions();
            int waiting = 0;
            for (int k = 0; k < 100; k++) {
                int p = partitions.partitionOf(client.node().serializer().toBytes("k" + k));
                if (leaver.member().equals(partitions.table().primary(p))) waiting++;
            }
            assertTrue(waiting > 0, "the member that joined is the primary of some keys");
            AtomicInteger merged = new AtomicInteger();
            AtomicReference<Throwable> failed = new AtomicReference<>();
            for (int k = 0; k < 100; k++) {
                String key = "k" + k;
                client.run("merge " + key, () -> {
                    try {
                        map.merge(key, 1, Integer::sum);
                        merged.incrementAndGet();
                    } catch (RuntimeException e) {
                        failed.set(e);
                    }
                });
            }
            sim.runFor(Duration.ofMillis(100));
            assertEquals(100 - waiting, merged.get(), "only the keys of the member that joined wait");
            leaver.shutdown();
            sim.runFor(Duration.ofMillis(500));
            assertNull(failed.get());
            assertEquals(100, merged.get());
            for (int k = 0; k < 100; k++) assertEquals(11, map.get("k" + k));
        });
    }

    private static final UnaryOperator<Simulation.Builder> SHORT_CALLS =
            b -> b.nodes(n -> n.partitionCount(1).backupCount(1).callTimeout(Duration.ofMillis(100)));

    @Test
    void thePrimaryUsesTheApparentAgeIncludingClockSkewToRejectAnOvertakenWrite() {
        for (long ahead : new long[] {0, 89, 90, 91, 500}) {
            Seeds.seeds().forEach(seed -> {
                var walls = List.of(new SimWallClock(), new SimWallClock(), new SimWallClock());
                Seeds.runOne(
                        seed,
                        b -> {
                            SHORT_CALLS.apply(b);
                            for (int i = 0; i < walls.size(); i++) {
                                var wall = walls.get(i);
                                b.node("node-" + (i + 1), n -> n.clock(wall));
                            }
                            return b;
                        },
                        sim -> {
                            walls.forEach(w -> w.base = sim.scheduler().clock());
                            var c = new Cluster(sim);
                            var remote = c.client.<String, String>map("m").withConsistency(Consistency.ONE);
                            var local = c.primary.<String, String>map("m").withConsistency(Consistency.ONE);
                            var result = new AtomicReference<String>();
                            sim.network().latency(Duration.ofMillis(10), Duration.ofMillis(10));
                            var firstWrite = new AtomicBoolean();
                            c.client.run("first write", () -> {
                                remote.set("empty", "first");
                                firstWrite.set(true);
                            });
                            c.client.run("in flight", () -> {
                                try {
                                    remote.set("k", "remote");
                                    result.set("applied");
                                } catch (Maps.SupersededException e) {
                                    result.set("superseded");
                                }
                            });
                            sim.runFor(Duration.ofMillis(1));
                            // Advance only the primary's wall clock after dispatch. The RPC takes
                            // 10 ms each way, well within its 100 ms monotonic timeout.
                            walls.get(c.nodes.indexOf(c.primary)).offset = ahead;
                            local.set("k", "local");
                            sim.await("write answered", () -> result.get() != null, Duration.ofSeconds(1));
                            sim.await("first write answered", firstWrite::get, Duration.ofSeconds(1));
                            assertEquals("first", local.get("empty"));
                            boolean late = ahead + 10 >= 100;
                            assertEquals(late ? "superseded" : "applied", result.get(), "offset " + ahead);
                            assertEquals(late ? "local" : "remote", local.get("k"), "offset " + ahead);
                        });
            });
        }
    }

    /**
     * The first attempt of set(k, A) is held 500 ms on the network, past the 100 ms call timeout;
     * the attempt sent again succeeds, then set(k, B) is acknowledged. The held attempt then
     * reaches the primary: it is late and a newer version is there, so it writes nothing.
     */
    @Test
    void aLateFirstAttemptDoesNotOverwriteALaterAcknowledgedWrite() {
        Seeds.check(SHORT_CALLS, sim -> {
            var c = new Cluster(sim);
            LegioMap<String, String> map = c.client.map("m");
            map.put("k", "initial");
            AtomicReference<String> done = new AtomicReference<>();
            sim.network().latency(Duration.ofMillis(500), Duration.ofMillis(500));
            c.client.run("writer", () -> {
                map.set("k", "A");
                map.set("k", "B");
                done.set("set(A), set(B) returned");
            });
            sim.runFor(Duration.ofMillis(10));
            sim.network().latency(Duration.ofMillis(1), Duration.ofMillis(1));
            sim.await("both sets acknowledged", () -> done.get() != null, Duration.ofSeconds(5));
            assertEquals("B", map.get("k"));
            sim.runFor(Duration.ofSeconds(2));
            assertEquals("B", map.get("k"), "the last acknowledged write stays");
        });
    }

    /**
     * set(k, A) is applied but its answer comes after the call timeout; the attempt sent again finds
     * the value it would write, written since the first attempt left: it writes nothing, and a
     * listener gets one event, not two.
     */
    @Test
    void aSetSentAgainAfterALostAnswerGivesOneEvent() {
        Seeds.check(SHORT_CALLS, sim -> {
            var c = new Cluster(sim);
            LegioMap<String, String> map = c.client.map("m");
            var recorder = new SimulatedEntryListenerTest.Recorder<String, String>();
            map.addEntryListener(recorder, true);
            map.put("k", "initial");
            sim.await("first event", () -> recorder.size() == 1, Duration.ofSeconds(5));
            AtomicBoolean done = new AtomicBoolean();
            sim.network().latency(Duration.ofMillis(60), Duration.ofMillis(60));
            c.client.run("writer", () -> {
                map.set("k", "A"); // applied at 60 ms, answered at 120 ms: after the 100 ms timeout
                done.set(true);
            });
            sim.runFor(Duration.ofMillis(70));
            sim.network().latency(Duration.ofMillis(1), Duration.ofMillis(1));
            sim.await("set acknowledged", done::get, Duration.ofSeconds(5));
            sim.runFor(Duration.ofSeconds(2));
            assertEquals("A", map.get("k"));
            long events = recorder.events().stream()
                    .filter(e -> "A".equals(e.newValue()))
                    .count();
            assertEquals(1, events, "events setting A: " + recorder.events());
        });
    }

    @Test
    void aSetResentAfterALostAnswerLeavesAnInterveningWriteOrRemovalAlone() {
        Seeds.check(SHORT_CALLS, sim -> interveningWrite(sim, false, false));
        Seeds.check(SHORT_CALLS, sim -> interveningWrite(sim, false, true));
    }

    @Test
    void aPutAllResentAfterALostAnswerLeavesAnInterveningWriteOrRemovalAlone() {
        Seeds.check(SHORT_CALLS, sim -> interveningWrite(sim, true, false));
        Seeds.check(SHORT_CALLS, sim -> interveningWrite(sim, true, true));
    }

    /** Return after the primary receives the request (60 ms), before the client times out (100 ms). */
    private static AtomicBoolean writeWithLateReply(Cluster c, Runnable write) {
        AtomicBoolean done = new AtomicBoolean();
        c.sim.network().latency(Duration.ofMillis(60), Duration.ofMillis(60));
        c.client.run("writer", () -> {
            write.run();
            done.set(true);
        });
        c.sim.runFor(Duration.ofMillis(70));
        c.sim.network().latency(Duration.ofMillis(1), Duration.ofMillis(1));
        assertFalse(done.get());
        return done;
    }

    private static void interveningWrite(Simulation sim, boolean batch, boolean remove) {
        var c = new Cluster(sim);
        LegioMap<String, String> map = c.client.map("m");
        LegioMap<String, String> local = c.primary.map("m");
        var recorder = new SimulatedEntryListenerTest.Recorder<String, String>();
        local.addEntryListener(recorder, true);
        AtomicBoolean done = writeWithLateReply(c, () -> {
            if (batch) map.putAll(Map.of("k", "A"));
            else map.set("k", "A");
        });
        assertEquals("A", local.get("k"));
        if (remove) local.remove("k");
        else local.set("k", "B");
        String expected = remove ? null : "B";
        assertEquals(expected, local.get("k"));
        sim.await("writer acknowledged", done::get, Duration.ofSeconds(5));
        sim.runFor(Duration.ofSeconds(2));
        assertEquals(expected, map.get("k"));
        assertEquals(
                Arrays.asList("A", expected),
                recorder.events().stream().map(e -> e.newValue()).toList());
    }

    @Test
    void aLostRequestDoesNotMistakeAnEarlierWriteForItsOwn() {
        for (long skew : new long[] {0, 25}) {
            Seeds.check(b -> SHORT_CALLS.apply(b.clockSkew(Duration.ofMillis(skew))), sim -> {
                var c = new Cluster(sim);
                LegioMap<String, String> map = c.client.map("m");
                LegioMap<String, String> local = c.primary.map("m");
                // Even with no skew the primary can have a higher logical counter this millisecond.
                local.set("k", "prior");
                local.set("batch", "prior");
                var done = new AtomicInteger();
                sim.network().lossRate(1);
                c.client.run("set", () -> {
                    map.set("k", "A");
                    done.incrementAndGet();
                });
                c.client.run("putAll", () -> {
                    map.putAll(Map.of("batch", "A"));
                    done.incrementAndGet();
                });
                sim.runFor(Duration.ofMillis(10));
                sim.network().lossRate(0);
                sim.await("writes acknowledged", () -> done.get() == 2, Duration.ofSeconds(5));
                assertEquals("A", local.get("k"));
                assertEquals("A", local.get("batch"));
            });
        }
    }

    @Test
    void aBackupSentBeforeClearCannotBringAnEntryBack() {
        Seeds.check(SHORT_CALLS, sim -> {
            var c = new Cluster(sim);
            var map = c.primary.<String, String>map("m");
            // set returns after waiting 50 ms for its backup. Clear overtakes that copy.
            sim.network().latency(Duration.ofMillis(80), Duration.ofMillis(80));
            map.set("before", "old");
            sim.network().latency(Duration.ofMillis(1), Duration.ofMillis(1));
            assertEquals("old", map.get("before"));
            var backup = c.backup.<String, String>map("m");
            assertEquals(0, backup.localStats().backupEntries(), "the copy is in flight");
            c.client.map("m").clear();
            assertNull(map.get("before"));
            assertEquals(1, map.localStats().puts(), "clear keeps the counters");
            sim.runFor(Duration.ofMillis(100));
            assertEquals(0, backup.localStats().backupEntries(), "the late copy was discarded");
            map.set("after", "new");
            sim.runFor(Duration.ofSeconds(65)); // two comparisons of the copies
            assertNull(map.get("before"));
            assertEquals("new", map.get("after"));
            c.primary.crash();
            sim.awaitMembers(2, c.client, c.backup);
            assertNull(backup.get("before"));
            assertEquals("new", backup.get("after"));
            backup.set("before", "again");
            assertEquals("again", c.client.map("m").get("before"));
        });
    }

    @Test
    void clearAllowsOneRoundTripToThePrimaryAndOneToItsBackup() {
        Seeds.check(SHORT_CALLS, sim -> {
            var c = new Cluster(sim);
            var map = c.client.<String, String>map("m");
            map.set("before", "old");
            // 70 ms round-trip to the backup, longer than the primary's 50 ms wait.
            // A single request fits the 100 ms timeout, two round-trips do not.
            sim.network().latency(Duration.ofMillis(35), Duration.ofMillis(35));
            map.clear();
            assertEquals(0, c.backup.map("m").localStats().backupEntries());
            assertNull(map.get("before"));
        });
    }

    @Test
    void clearingTheMapDoesNotForgetTheReceiptOfAnUnansweredSet() {
        Seeds.check(SHORT_CALLS, sim -> {
            var c = new Cluster(sim);
            LegioMap<String, String> map = c.client.map("m");
            LegioMap<String, String> local = c.primary.map("m");
            AtomicBoolean done = writeWithLateReply(c, () -> map.set("k", "A"));
            assertEquals("A", local.get("k"));
            local.clear();
            assertNull(local.get("k"));
            sim.await("set acknowledged", done::get, Duration.ofSeconds(5));
            assertNull(local.get("k"));
        });
    }

    /**
     * set(k, A) or putAll is applied and copied to the backup, its answer comes late, and the
     * primary then writes B over k, or removes it, and crashes. The attempt sent again reaches the
     * backup, now primary: it knows the write from its copy, answers it as applied and leaves the
     * newer write alone.
     */
    @Test
    void aNewPrimaryKnowsTheWritesItsPredecessorCopiedToIt() {
        for (boolean batch : new boolean[] {false, true}) {
            for (boolean remove : new boolean[] {false, true}) {
                Seeds.check(SHORT_CALLS, sim -> newPrimaryKnowsTheWrite(sim, batch, remove));
            }
        }
    }

    private static void newPrimaryKnowsTheWrite(Simulation sim, boolean batch, boolean remove) {
        var c = new Cluster(sim);
        LegioMap<String, String> map = c.client.map("m");
        LegioMap<String, String> local = c.primary.map("m");
        AtomicReference<Exception> failed = new AtomicReference<>();
        AtomicBoolean done = writeWithLateReply(c, () -> {
            try {
                if (batch) map.putAll(Map.of("k", "A"));
                else map.set("k", "A");
            } catch (LegioException e) {
                failed.set(e);
            }
        });
        assertEquals("A", local.get("k"));
        if (remove) assertEquals("A", local.remove("k"));
        else local.set("k", "B");
        c.primary.crash(); // before the attempt sent again reaches it; the copy of A is on its way
        sim.awaitMembers(2, c.client, c.backup);
        sim.await("writer finished", done::get, Duration.ofSeconds(30));
        assertNull(failed.get(), () -> "the write was applied: " + failed.get());
        assertEquals(remove ? null : "B", map.get("k"));
    }

    /**
     * The primary applies set(k, A) and copies it to its backup, then the client loses the answer
     * and the primary leaves. The attempt sent again reaches the backup, now primary, which answers
     * it as applied: the set returns, and k changed once.
     */
    @Test
    void aSetSentAgainToTheNewPrimaryIsAnsweredWithoutASecondWrite() {
        Seeds.check(ONE_PARTITION, sim -> {
            var c = new Cluster(sim);
            LegioMap<String, String> map = c.client.map("m");
            var recorder = new SimulatedEntryListenerTest.Recorder<String, String>();
            c.backup.<String, String>map("m").addEntryListener(recorder, true);
            map.put("k", "initial");
            sim.await("first event", () -> recorder.size() == 1, Duration.ofSeconds(5));
            AtomicBoolean applied = new AtomicBoolean();
            sim.network().observeRequests(bytes -> {
                if (ByteBuffer.wrap(bytes).getShort() == Backup.TYPE.id() && applied.compareAndSet(false, true)) {
                    // the primary applied the write and copies it: its answer to the client is lost
                    sim.partition(List.of(c.client), List.of(c.primary));
                    sim.scheduler()
                            .at(
                                    null,
                                    Duration.ofMillis(50),
                                    "isolate the primary",
                                    () -> sim.network().isolate(c.primary.host()));
                }
            });
            map.set("k", "A"); // no unknown outcome: the new primary knows the write
            sim.network().observeRequests(bytes -> {});
            assertTrue(applied.get(), "the set reached the primary");
            sim.awaitMembers(2, c.client, c.backup);
            assertEquals("A", map.get("k"));
            sim.runFor(Duration.ofSeconds(2));
            long events = recorder.events().stream()
                    .filter(e -> "A".equals(e.newValue()))
                    .count();
            assertEquals(1, events, "events setting A: " + recorder.events());
        });
    }

    @Test
    void anInterruptedTransferNeverConfirmsASetWhoseEntryDidNotArrive() {
        transferBeforeRetry(false, true);
    }

    @Test
    void anInterruptedTransferNeverConfirmsAPutAllWhoseEntryDidNotArrive() {
        transferBeforeRetry(true, true);
    }

    @Test
    void aCompleteTransferConfirmsTheWritesWithoutReplayingThemOverNewerValues() {
        transferBeforeRetry(false, false);
        transferBeforeRetry(true, false);
    }

    private static void transferBeforeRetry(boolean batch, boolean interrupt) {
        Seeds.runOne(
                1,
                b -> b.nodes(n -> n.partitionCount(1).backupCount(1).callTimeout(Duration.ofMillis(150)))
                        .node("node-2", n -> n.liteMember(true)),
                sim -> {
                    SimNode source = sim.start();
                    SimNode client = sim.start();
                    sim.awaitMembers(2, source, client);
                    LegioMap<Integer, byte[]> map = client.map("m");
                    // Two attempts, each big enough to force the transfer into two chunks. Both
                    // reach the sole data member at 100 ms. Their answers arrive after the timeout.
                    byte[] value = new byte[600_000];
                    AtomicInteger finished = new AtomicInteger();
                    AtomicInteger unknown = new AtomicInteger();
                    sim.network().latency(Duration.ofMillis(100), Duration.ofMillis(100));
                    for (int key : List.of(1, 2)) {
                        client.run("writer-" + key, () -> {
                            try {
                                if (batch) map.putAll(Map.of(key, value));
                                else map.set(key, value);
                            } catch (UnknownOutcomeException e) {
                                unknown.incrementAndGet();
                            }
                            finished.incrementAndGet();
                        });
                    }
                    sim.runFor(Duration.ofMillis(120));
                    sim.network().latency(Duration.ofMillis(1), Duration.ofMillis(1));
                    assertEquals(2, source.map("m").size());
                    AtomicInteger pulls = new AtomicInteger();
                    sim.network().observeRequests(bytes -> {
                        if (ByteBuffer.wrap(bytes).getShort() == Pull.TYPE.id()
                                && pulls.incrementAndGet() == 2
                                && interrupt) {
                            sim.network().isolate(source.host());
                        }
                    });
                    SimNode target = sim.start();
                    sim.await("second pull", () -> pulls.get() >= 2, Duration.ofSeconds(2));
                    assertTrue(target.node().partitions().isPrimary(0));
                    if (!interrupt) {
                        sim.await(
                                "copy merged", () -> target.node().partitions().serves(0), Duration.ofSeconds(2));
                        LegioMap<Integer, byte[]> local = target.map("m");
                        assertEquals(2, local.size());
                        for (int key : List.of(1, 2)) local.set(key, new byte[] {42});
                    }
                    assertEquals(0, finished.get());
                    source.crash();
                    sim.awaitMembers(2, target, client);
                    sim.await("both calls returned", () -> finished.get() == 2, Duration.ofSeconds(30));
                    if (interrupt) {
                        assertEquals(1, map.size(), "only the first chunk arrived, neither write was replayed");
                        assertEquals(2, unknown.get(), "neither receipt was confirmed by a complete transfer");
                    } else {
                        assertEquals(0, unknown.get());
                        for (int key : List.of(1, 2)) assertEquals(42, map.get(key)[0]);
                    }
                });
    }

    /**
     * The primary restarts under the same identity, and the client sends its first attempt of a set
     * before it hears of the new process: nothing ran, the set is applied.
     */
    @Test
    void aFirstAttemptToAPrimaryRestartedUnderTheSameIdentityIsApplied() {
        Seeds.check(ONE_PARTITION, sim -> {
            var c = new Cluster(sim);
            LegioMap<String, String> map = c.client.map("m");
            map.set("k", "before");
            c.primary.crash();
            SimNode restarted = sim.start(c.primary.host());
            map.set("k", "after");
            sim.awaitMembers(3, c.client, c.backup, restarted);
            assertEquals("after", map.get("k"));
            assertEquals("after", restarted.<String, String>map("m").get("k"));
        });
    }

    @Test
    void aLateOriginalCannotResurrectAnEntryAfterClearAndReceiptEviction() {
        Seeds.runOne(1L, SHORT_CALLS, sim -> {
            var c = new Cluster(sim);
            LegioMap<String, String> map = c.client.map("m");
            AtomicBoolean done = new AtomicBoolean();
            sim.network().latency(Duration.ofMillis(500), Duration.ofMillis(500));
            c.client.run("writer", () -> {
                map.set("k", "A");
                done.set(true);
            });
            sim.runFor(Duration.ofMillis(10));
            sim.network().latency(Duration.ofMillis(1), Duration.ofMillis(1));
            sim.await("retry acknowledged", done::get, Duration.ofMillis(300));
            assertEquals("A", map.get("k"));
            map.clear();
            var entries = new LinkedHashMap<String, String>();
            for (int i = 0; i < 300; i++) entries.put("other" + i, "B");
            map.putAll(entries);
            assertNull(map.get("k"));
            sim.runFor(Duration.ofSeconds(2));
            assertNull(map.get("k"));
        });
    }

    @Test
    void losingTheAnswerToTheFirstPieceOfPutAllDoesNotMarkTheUnsentRestAsRetried() {
        Seeds.runOne(1L, SHORT_CALLS, sim -> {
            var c = new Cluster(sim);
            LegioMap<String, String> map = c.client.map("m");
            LegioMap<String, String> local = c.primary.map("m");
            var entries = new LinkedHashMap<String, String>();
            entries.put("first", "x".repeat(1024 * 1024));
            entries.put("rest", "A");
            AtomicBoolean done = writeWithLateReply(c, () -> map.putAll(entries));
            assertTrue(local.containsKey("first"));
            assertNull(local.get("rest"));
            local.set("first", "B");
            local.set("rest", "B");
            sim.await("putAll acknowledged", done::get, Duration.ofSeconds(5));
            sim.runFor(Duration.ofSeconds(2));
            assertEquals("B", map.get("first"), "the first piece was applied before B");
            assertEquals("A", map.get("rest"), "the second piece was sent only after B");
        });
    }

    /**
     * put(k, A) waits in the queue of a frozen primary; its caller gives up, the primary is declared
     * dead, and put(k, B) is acknowledged by the backup turned primary. The frozen member then wakes
     * and reads put(k, A), long after its caller gave up: it must not overwrite B, on any member.
     */
    @Test
    void aWriteLeftWaitingOnAFrozenPrimaryDoesNotOverwriteANewerOneAfterItWakes() {
        Seeds.check(ONE_PARTITION, sim -> {
            var c = new Cluster(sim);
            LegioMap<String, String> map = c.client.map("m");
            waitForWriteToFail(c, map);
            map.put("k", "B");
            assertEquals("B", map.get("k"));
            c.primary.resume();
            sim.awaitMembers(3, c.client, c.backup, c.primary);
            sim.runFor(Duration.ofSeconds(15));
            for (SimNode node : c.nodes) {
                assertEquals("B", node.<String, String>map("m").get("k"), "read on " + node);
            }
        });
    }

    /**
     * The same frozen primary with grouped writes that are not sets: removeAll and executeOnKeys,
     * without a level, wait in its queue until their callers give up; newer values are then
     * acknowledged by the backup turned primary. Once the frozen member wakes, neither the late
     * removal nor the late processor changes them.
     */
    @Test
    void groupedWritesLeftWaitingOnAFrozenPrimaryDoNotOverwriteNewerOnesAfterItWakes() {
        Seeds.check(ONE_PARTITION, sim -> {
            var c = new Cluster(sim);
            LegioMap<String, String> map = c.client.map("m");
            map.put("removed", "0");
            map.put("processed", "0");
            c.primary.pause();
            AtomicInteger gaveUp = new AtomicInteger();
            c.client.run("removeAll on the frozen primary", () -> {
                try {
                    map.removeAll(Set.of("removed"));
                } catch (LegioException e) {
                    gaveUp.incrementAndGet();
                }
            });
            c.client.run("executeOnKeys on the frozen primary", () -> {
                try {
                    map.executeOnKeys(Set.of("processed"), e -> {
                        e.setValue("A");
                        return null;
                    });
                } catch (LegioException e) {
                    gaveUp.incrementAndGet();
                }
            });
            sim.await("both grouped writes gave up", () -> gaveUp.get() == 2, Duration.ofSeconds(30));
            sim.awaitMembers(2, c.client, c.backup);
            map.put("removed", "B");
            map.put("processed", "B");
            c.primary.resume();
            sim.awaitMembers(3, c.client, c.backup, c.primary);
            sim.runFor(Duration.ofSeconds(15));
            for (SimNode node : c.nodes) {
                LegioMap<String, String> seen = node.map("m");
                assertEquals("B", seen.get("removed"), "removed, read on " + node);
                assertEquals("B", seen.get("processed"), "processed, read on " + node);
            }
        });
    }

    /**
     * put(k, A) reaches the frozen primary itself (its own API, or an HTTP request it serves) and
     * waits there; the member is declared dead and put(k, B) is acknowledged by the backup turned
     * primary. Once the frozen member wakes and runs put(k, A) with its stale view, B stays on
     * every member.
     */
    @Test
    void aWriteReceivedByAFrozenPrimaryDoesNotOverwriteANewerOneAfterItWakes() {
        Seeds.check(ONE_PARTITION, sim -> {
            var c = new Cluster(sim);
            LegioMap<String, String> map = c.client.map("m");
            LegioMap<String, String> onPrimary = c.primary.map("m");
            map.put("k", "0");
            c.primary.pause();
            AtomicReference<Object> late = new AtomicReference<>();
            c.primary.run("a write received by the frozen member", () -> {
                try {
                    late.set(String.valueOf(onPrimary.put("k", "A")));
                } catch (LegioException e) {
                    late.set(e);
                }
            });
            sim.awaitMembers(2, c.client, c.backup);
            map.put("k", "B");
            assertEquals("B", map.get("k"));
            c.primary.resume();
            sim.await("the late write answered", () -> late.get() != null, Duration.ofSeconds(60));
            sim.awaitMembers(3, c.client, c.backup, c.primary);
            sim.runFor(Duration.ofSeconds(15));
            for (SimNode node : c.nodes) {
                assertEquals(
                        "B", node.<String, String>map("m").get("k"), "read on " + node + ", late write: " + late.get());
            }
        });
    }

    private static final UnaryOperator<Simulation.Builder> ONE_PERSISTENT_PARTITION =
            b -> b.nodes(n -> n.partitionCount(1)
                    .backupCount(1)
                    .persistentMaps("m")
                    .persistenceSync(io.fginc.legio.LegioConfig.PersistenceSync.ALWAYS));

    /**
     * clear() of a persistent map, called on the frozen primary itself, waits there; a newer value
     * is acknowledged by the backup turned primary. The clear, run once the member wakes, does not
     * remove it.
     */
    @Test
    void aClearReceivedByAFrozenPrimaryDoesNotRemoveANewerValueAfterItWakes() {
        Seeds.check(ONE_PERSISTENT_PARTITION, sim -> {
            var c = new Cluster(sim);
            LegioMap<String, String> map = c.client.map("m");
            LegioMap<String, String> onPrimary = c.primary.map("m");
            map.put("k", "0");
            c.primary.pause();
            AtomicReference<Object> late = new AtomicReference<>();
            c.primary.run("a clear received by the frozen member", () -> {
                try {
                    onPrimary.clear();
                    late.set("cleared");
                } catch (LegioException e) {
                    late.set(e);
                }
            });
            sim.awaitMembers(2, c.client, c.backup);
            map.put("k", "B");
            c.primary.resume();
            sim.await("the late clear answered", () -> late.get() != null, Duration.ofSeconds(60));
            sim.awaitMembers(3, c.client, c.backup, c.primary);
            sim.runFor(Duration.ofSeconds(15));
            for (SimNode node : c.nodes) {
                assertEquals(
                        "B", node.<String, String>map("m").get("k"), "read on " + node + ", late clear: " + late.get());
            }
        });
    }

    /**
     * clear() of a persistent map, called on another member: the frozen primary does not answer, the
     * clear goes on without it once it is declared dead, and a newer value is acknowledged. The
     * request that waited on the frozen member, run once it wakes, does not remove that value.
     */
    @Test
    void aClearLeftWaitingOnAFrozenPrimaryDoesNotRemoveANewerValueAfterItWakes() {
        Seeds.check(ONE_PERSISTENT_PARTITION, sim -> {
            var c = new Cluster(sim);
            LegioMap<String, String> map = c.client.map("m");
            map.put("k", "0");
            c.primary.pause();
            AtomicReference<Object> cleared = new AtomicReference<>();
            c.client.run("clear while the primary is frozen", () -> {
                try {
                    map.clear();
                    cleared.set("cleared");
                } catch (LegioException e) {
                    cleared.set(e);
                }
            });
            sim.await("the clear answered", () -> cleared.get() != null, Duration.ofSeconds(60));
            sim.awaitMembers(2, c.client, c.backup);
            map.put("k", "B");
            c.primary.resume();
            sim.awaitMembers(3, c.client, c.backup, c.primary);
            sim.runFor(Duration.ofSeconds(15));
            for (SimNode node : c.nodes) {
                assertEquals(
                        "B", node.<String, String>map("m").get("k"), "read on " + node + ", clear: " + cleared.get());
            }
        });
    }

    /**
     * The same frozen primary, without a second write: the late put(k, A), reported to its caller as
     * failed, never shows up once the primary wakes.
     */
    @Test
    void aWriteLeftWaitingOnAFrozenPrimaryDoesNotAppearAfterItWakes() {
        Seeds.check(ONE_PARTITION, sim -> {
            var c = new Cluster(sim);
            LegioMap<String, String> map = c.client.map("m");
            waitForWriteToFail(c, map);
            assertNull(map.get("k"));
            c.primary.resume();
            sim.awaitMembers(3, c.client, c.backup, c.primary);
            sim.runFor(Duration.ofSeconds(15));
            for (SimNode node : c.nodes) {
                assertNull(node.<String, String>map("m").get("k"), "read on " + node);
            }
        });
    }

    private static void waitForWriteToFail(Cluster c, LegioMap<String, String> map) {
        c.primary.pause();
        AtomicReference<Object> first = new AtomicReference<>();
        c.client.run("write to the frozen primary", () -> {
            try {
                first.set(String.valueOf(map.put("k", "A")));
            } catch (LegioException e) {
                first.set(e);
            }
        });
        c.sim.await("the first write gave up", () -> first.get() != null, Duration.ofSeconds(30));
        assertTrue(first.get() instanceof LegioException, "the frozen primary answered " + first.get());
        c.sim.awaitMembers(2, c.client, c.backup);
    }
}
