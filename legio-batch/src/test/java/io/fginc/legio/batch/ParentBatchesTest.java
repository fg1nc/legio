package io.fginc.legio.batch;

import static org.junit.jupiter.api.Assertions.*;

import app.pricing.Doubled;
import app.pricing.Failing;
import app.pricing.Partial;
import app.pricing.Position;
import app.pricing.Rates;
import app.pricing.Scenario;
import app.pricing.Total;
import app.pricing.TwoDates;
import io.fginc.legio.AffinityKey;
import io.fginc.legio.ClusterJobs;
import io.fginc.legio.ClusterJobs.MapOutput;
import io.fginc.legio.ClusterJobs.State;
import io.fginc.legio.JobRefusedException;
import io.fginc.legio.LegioConfig.PersistenceSync;
import io.fginc.legio.LegioNode;
import io.fginc.legio.MemberContext;
import io.fginc.legio.StoredKeys;
import io.fginc.legio.TestCrash;
import io.fginc.legio.api.LegioException;
import io.fginc.legio.api.UnknownOutcomeException;
import io.fginc.legio.batch.internal.BatchLog;
import io.fginc.legio.batch.internal.CodeLoader;
import io.fginc.legio.batch.protocol.ParentBatches;
import io.fginc.legio.compute.protocol.DurableJobs;
import io.fginc.legio.sample.Shock;
import io.fginc.legio.sample.Shocks;
import java.lang.reflect.Proxy;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CyclicBarrier;
import java.util.function.Consumer;
import org.junit.jupiter.api.Test;

class ParentBatchesTest extends DurableCluster {
    private static final long FUTURE = 60_000;

    private static ParentBatches parent(LegioNode node, String name) {
        return ParentBatches.on(node, "objects", name);
    }

    private FrozenCode code(DurableBatches batches) throws Exception {
        return batches.freezeCode(
                classes("app.jar", Failing.class, Scenario.class, Position.class, Rates.class, Total.class),
                rate("rate.jar", "100"));
    }

    private static void awaitState(ParentBatches parent, String id, State state) throws Exception {
        await(id + " " + state, () -> parent.child(id).state() == state);
    }

    private void awaitCall(Path calls, long index) throws Exception {
        await(
                "index " + index,
                () -> Files.exists(calls)
                        && Files.readAllLines(calls).stream().anyMatch(line -> Long.parseLong(line) >= index));
    }

    private static void refused(JobRefusedException.Reason reason, org.junit.jupiter.api.function.Executable call) {
        assertEquals(reason, assertThrows(JobRefusedException.class, call).reason());
    }

    @Test
    void anotherMemberFollowsCancelsAndReadsTheBatchesOfAParent() throws Exception {
        var node = startAll();
        load(node);
        var batches = DurableBatches.on(node, "objects");
        var code = code(batches);
        var positions = batches.freeze("positions", "positions");
        var calls = tmp.resolve("calls");
        var blocked = new DurableBatch<>(0, 300, new Scenario(1, calls.toString(), 256), code, CREDITS, "results-long")
                .reading(positions);
        var first = parent(node, "close");
        assertNull(first.child("long"));
        assertTrue(first.submit("long", blocked).created());
        awaitCall(calls, 256);

        // The member that submitted disappears. The next one has the same rights, whatever its name.
        nodes.remove(node);
        TestCrash.crash(node);
        awaitCopies();
        var next = nodes.getFirst();
        var second = parent(next, "close");
        await("the first segment", () -> second.child("long").saved() == 256);
        var child = second.child("long");
        assertEquals(300, child.toExclusive());
        assertEquals("results-long", child.outputMap());
        assertThrows(IllegalStateException.class, child::output);
        assertTrue(second.cancel("long"));
        assertTrue(second.cancel("long"), "asked again");
        assertEquals(State.CANCELLED, second.child("long").state());

        start("A", config -> config);
        awaitCopies();
        assertFalse(second.submit("long", blocked).created());
        assertEquals(State.CANCELLED, second.child("long").state(), "the same request does not start it again");

        var third = parent(nodes.get(1), "close");
        third.submit("short", new DurableBatch<>(0, 300, new Scenario(1), code, CREDITS, "results").reading(positions));
        awaitState(second, "short", State.SUCCEEDED);
        assertEquals(new MapOutput("results", 300), second.child("short").output());
        assertResults(next, 0, 300, 1);
        assertFalse(second.cancel("short"), "it finished first");
        assertTrue(second.forget("short"));
        assertNull(third.child("short"));
        assertNull(next.jobs().registrations().stream()
                .filter(job -> job.id().equals("short"))
                .findAny()
                .orElse(null));
    }

    @Test
    void aParentGetsNoRightOnOtherBatchesAndGivesNone() throws Exception {
        var node = startAll();
        load(node);
        var batches = DurableBatches.on(node, "objects");
        var code = code(batches);
        var positions = batches.freeze("positions", "positions");
        var calls = tmp.resolve("calls");
        var batch = new DurableBatch<>(0, 10, new Scenario(1, calls.toString(), 0), code, CREDITS, "results")
                .reading(positions);
        batches.submit("ordinary", batch);
        var owner = parent(node, "close");
        owner.submit("owned", batch);

        // The name of a member gives nothing, and neither does the same definition.
        for (String name : List.of("A", "close", "other")) {
            for (var member : nodes) {
                var stranger = parent(member, name);
                assertThrows(SecurityException.class, () -> stranger.child("ordinary"));
                assertThrows(SecurityException.class, () -> stranger.cancel("ordinary"));
                assertThrows(SecurityException.class, () -> stranger.forget("ordinary"));
                refused(JobRefusedException.Reason.CONFLICT, () -> stranger.submit("ordinary", batch));
                if (name.equals("close")) continue;
                assertThrows(SecurityException.class, () -> stranger.child("owned"));
                assertThrows(SecurityException.class, () -> stranger.cancel("owned"));
                assertThrows(SecurityException.class, () -> stranger.forget("owned"));
                refused(JobRefusedException.Reason.CONFLICT, () -> stranger.submit("owned", batch));
            }
        }
        for (var member : nodes) {
            // Not even the member where the parent submitted.
            assertThrows(SecurityException.class, () -> member.jobs().status("owned"));
            assertThrows(SecurityException.class, () -> member.jobs().cancel("owned"));
            assertThrows(SecurityException.class, () -> member.jobs().remove("owned"));
            var ordinary = DurableBatches.on(member, "objects");
            assertThrows(SecurityException.class, () -> ordinary.forget("owned"));
            refused(JobRefusedException.Reason.CONFLICT, () -> ordinary.submit("owned", batch));
            if (member == node) continue;
            assertThrows(SecurityException.class, () -> member.jobs().status("ordinary"));
            assertThrows(SecurityException.class, () -> member.jobs().cancel("ordinary"));
            assertThrows(SecurityException.class, () -> ordinary.forget("ordinary"));
            assertFalse(ordinary.submit("ordinary", batch).created(), "an ordinary batch keeps its receipt");
        }
        // Nobody stopped it: it still waits for a member, or runs until the file opens.
        awaitState(owner, "owned", State.RUNNING);

        // A job that is not a batch of anyone.
        node.jobs().submit("plain", context -> "done");
        assertThrows(SecurityException.class, () -> owner.cancel("plain"));
        for (String name : List.of("", "a/b", "a\nb", "x".repeat(201))) {
            assertThrows(IllegalArgumentException.class, () -> parent(node, name));
        }
        Files.createFile(Path.of(calls + ".open"));
        assertEquals(State.SUCCEEDED, finished(node, "ordinary").state());
        awaitState(owner, "owned", State.SUCCEEDED);
    }

    @Test
    void aCancellationHoldsWithoutAJob() throws Exception {
        var node = startAll();
        load(node);
        var batches = DurableBatches.on(node, "objects");
        var code = code(batches);
        var positions = batches.freeze("positions", "positions");
        var calls = tmp.resolve("calls");
        var batch = new DurableBatch<>(0, 10, new Scenario(1, calls.toString(), 0), code, CREDITS, "results")
                .reading(positions);
        parent(node, "close").submit("running", batch);
        awaitCall(calls, 0);

        // A former coordinator submits after the cancellation.
        var parent = parent(nodes.get(1), "close");
        assertTrue(parent.cancel("late"));
        assertNull(parent.child("late"));
        assertTrue(parent(node, "close").submit("late", batch).created());
        assertEquals(State.CANCELLED, parent.child("late").state());
        assertNull(MemberContext.of(node).engine(DurableJobs.class).state("late"));

        nodes.forEach(TestCrash::crash);
        nodes.clear();
        for (String name : VOTERS) start(name, config -> config);
        var again = parent(nodes.getFirst(), "close");
        // As soon as the maps answer, whether the job is already back or not.
        await("the cancellation", () -> {
            try {
                return again.cancel("running");
            } catch (LegioException notYet) {
                return false;
            }
        });
        awaitCopies();
        Files.createFile(Path.of(calls + ".open"));
        Thread.sleep(3_000);
        assertEquals(State.CANCELLED, again.child("running").state());
        assertEquals(State.CANCELLED, again.child("late").state());
        assertEquals(0, again.child("running").saved());

        // Forgotten, both identifiers serve again.
        for (String id : List.of("running", "late")) {
            assertTrue(again.forget(id));
            assertTrue(again.submit(id, batch).created());
            awaitState(again, id, State.SUCCEEDED);
        }
        assertTrue(again.cancel("never"));
        assertFalse(again.forget("never"));
        assertTrue(again.submit("never", batch).created());
        awaitState(again, "never", State.SUCCEEDED);
    }

    @Test
    void aCancellationAgainstASubmissionLeavesNothingRunning() throws Exception {
        var node = startAll();
        load(node);
        var batches = DurableBatches.on(node, "objects");
        var calls = tmp.resolve("calls");
        var batch = new DurableBatch<>(0, 10, new Scenario(1, calls.toString(), 0), code(batches), CREDITS, "results")
                .reading(batches.freeze("positions", "positions"));
        var submitter = parent(node, "close");
        var canceller = parent(nodes.get(1), "close");
        for (int round = 0; round < 12; round++) {
            String id = "job-" + round;
            long delay = round * 3L;
            var barrier = new CyclicBarrier(2);
            var submitted = CompletableFuture.runAsync(() -> unchecked(() -> {
                barrier.await();
                return submitter.submit(id, batch);
            }));
            barrier.await();
            Thread.sleep(delay);
            assertTrue(canceller.cancel(id));
            submitted.join();
            assertEquals(State.CANCELLED, canceller.child(id).state(), id);
        }
    }

    @Test
    void aCancellationJustBeforeTheJobStartsWins() throws Exception {
        var node = startAll();
        load(node);
        var batches = DurableBatches.on(node, "objects");
        var calls = tmp.resolve("calls");
        var parent = parent(nodes.get(1), "close");
        parent.submit(
                "model",
                new DurableBatch<>(0, 10, new Scenario(1, calls.toString(), 0), code(batches), CREDITS, "results")
                        .reading(batches.freeze("positions", "positions")));
        var store = batches.store();
        String digest = Catalog.Acceptance.decode(BatchLog.of(node, "objects").acceptance("model"))
                .digest();
        var plan = Plan.decode(store.get(Plan.KIND, digest));

        // Another member cancels while this one is about to create the job.
        var reached = new HashSet<String>();
        var cancelling = new Catalog(node, "objects", store, before("submit", id -> {
            reached.add(id);
            assertTrue(unchecked(() -> parent.cancel(id)));
        }));
        assertTrue(cancelling.accept("submitted", plan, digest, "parent/close").created());
        assertEquals(State.CANCELLED, parent.child("submitted").state());

        // The same when the batch lost its job: here, its submitter stops before creating it. A member that
        // has just joined puts lost jobs back once, by itself: a batch it took first proves nothing.
        var stopping = new Catalog(node, "objects", store, before("submit", id -> {
            throw new LegioException("stopped");
        }));
        String resumed = null;
        for (int round = 0; round < 10 && !reached.contains(resumed); round++) {
            String id = resumed = "resumed-" + round;
            assertThrows(UnknownOutcomeException.class, () -> stopping.accept(id, plan, digest, "parent/close"));
            cancelling.recover();
        }
        assertTrue(reached.contains(resumed), "every batch was put back by another member");
        assertEquals(State.CANCELLED, parent.child(resumed).state());
    }

    /// The jobs of the first member, where something happens before one operation.
    private DurableJobs before(String operation, Consumer<String> event) {
        var jobs = MemberContext.of(nodes.getFirst()).engine(DurableJobs.class);
        return (DurableJobs) Proxy.newProxyInstance(
                DurableJobs.class.getClassLoader(), new Class<?>[] {DurableJobs.class}, (proxy, method, arguments) -> {
                    if (method.getName().equals(operation)) event.accept((String) arguments[0]);
                    return method.invoke(jobs, arguments);
                });
    }

    private static <T> T unchecked(java.util.concurrent.Callable<T> action) {
        try {
            return action.call();
        } catch (Exception failure) {
            throw new IllegalStateException(failure);
        }
    }

    private record Leg(String desk, long id) implements AffinityKey, java.io.Serializable {
        @Override
        public Object affinityKey() {
            return desk;
        }
    }

    @Test
    void eachAttemptHasItsOwnRowsUntilOneIsPublishedAndExposed() throws Exception {
        var node = startAll();
        var parent = parent(node, "close");
        var other = parent(nodes.get(1), "close");
        parent.keep(List.of(), List.of());

        assertEquals(0, parent.attempts("exposure"));
        var numbers = new HashSet<Long>();
        var barrier = new CyclicBarrier(4);
        var calls = new ArrayList<CompletableFuture<List<Long>>>();
        for (var from : List.of(parent, other, parent(nodes.get(2), "close"), other)) {
            calls.add(CompletableFuture.supplyAsync(() -> unchecked(() -> {
                barrier.await();
                var got = new ArrayList<Long>();
                for (int i = 0; i < 5; i++) got.add(from.attempt("exposure"));
                return got;
            })));
        }
        for (var call : calls) numbers.addAll(call.join());
        assertEquals(20, numbers.size(), "no number is given twice");
        assertTrue(other.attempts("exposure") >= 20);
        assertEquals(0, parent.attempts("exposure-2"));

        // The rows are the stored bytes: what is exposed is read as if the application had written it.
        String first = parent.rows("exposure", 1);
        String second = parent.rows("exposure", 2);
        assertNotEquals(first, second);
        for (long i = 0; i < 300; i++) {
            node.<Leg, Long>memberMap(first).put(new Leg("desk-" + i % 7, i), i);
            node.<Leg, Long>memberMap(second).put(new Leg("desk-" + i % 7, i), -i);
        }
        var published = parent.publish("exposure", new MapOutput(first, 300));
        var member = MemberContext.of(node);
        var serializer = member.serializer(member.formats(), ParentBatchesTest.class.getClassLoader());
        for (int again = 0; again < 2; again++) {
            other.expose(
                    published, "exposure", key -> StoredKeys.encode(serializer, StoredKeys.decode(serializer, key)));
            var output = node.<Leg, Long>memberMap(parent.output("exposure"));
            assertEquals(300, output.size());
            for (long i = 0; i < 300; i++) assertEquals(i, output.get(new Leg("desk-" + i % 7, i)));
        }
        assertThrows(IllegalArgumentException.class, () -> member.storedMap("__legio.service-data:x"));
        parent.discard("exposure", 1);
        assertEquals(0, node.memberMap(first).size());
        assertEquals(300, node.memberMap(second).size(), "a later attempt keeps its rows");
        parent.discard("exposure", 2);
        assertEquals(0, node.memberMap(second).size());
        assertEquals(300, node.memberMap(parent.output("exposure")).size());

        // A copy that lost one entry is never given as whole.
        var rows = node.memberMap(parent.rows(published));
        assertEquals(300, rows.size());
        rows.remove(rows.keySet().iterator().next());
        var lost = assertThrows(MissingArtifactException.class, () -> other.rows(published));
        assertTrue(lost.getMessage().contains("has 299 of its 300 entries"), lost.getMessage());
    }

    @Test
    void oneOfTwoCompetingPublicationsWins() throws Exception {
        var node = startAll();
        var other = nodes.get(1);
        for (long i = 0; i < 200; i++) {
            node.<Long, Long>memberMap("attempt-1").put(i, i);
            node.<Long, Long>memberMap("attempt-2").put(i, -i);
        }
        var one = parent(node, "close");
        var two = parent(other, "close");
        assertThrows(IllegalStateException.class, () -> one.publish("early", new MapOutput("attempt-1", 200)));
        one.keep(List.of(), List.of());
        var wrong = assertThrows(IllegalStateException.class, () -> one.publish("x", new MapOutput("attempt-1", 199)));
        assertTrue(wrong.getMessage().contains("200 entries instead of 199"), wrong.getMessage());
        assertThrows(IllegalArgumentException.class, () -> one.publish("x", new MapOutput("nothing", 1)));
        assertThrows(IllegalArgumentException.class, () -> one.publish("x", new MapOutput("objects", 1)));
        assertNull(one.published("x"));

        var store = new ObjectStore(node, "objects");
        for (int round = 0; round < 5; round++) {
            String name = "exposure-" + round;
            var barrier = new CyclicBarrier(2);
            var first = CompletableFuture.supplyAsync(() -> unchecked(() -> {
                barrier.await();
                return one.publish(name, new MapOutput("attempt-1", 200));
            }));
            var second = CompletableFuture.supplyAsync(() -> unchecked(() -> {
                barrier.await();
                return two.publish(name, new MapOutput("attempt-2", 200));
            }));
            var winner = first.join();
            assertEquals(winner, second.join());
            assertEquals(winner, parent(nodes.get(2), "close").published(name));
            assertEquals(200, winner.entries());
            store.check(winner, (key, value) -> {});
        }
        // The copies that lost are gone.
        assertEquals(
                5,
                node.<String, byte[]>memberMap("objects").keySet().stream()
                        .filter(key -> key.startsWith("snapshot/") || key.startsWith("copy/"))
                        .count());

        // A late attempt gets what is published, even once its own map is gone.
        var published = one.published("exposure-0");
        node.<Long, Long>memberMap("attempt-2").clear();
        assertEquals(published, two.publish("exposure-0", new MapOutput("attempt-2", 200)));
        // Names belong to each parent, and never meet those of the application.
        var stranger = parent(node, "other");
        stranger.keep(List.of(), List.of());
        assertNull(stranger.published("exposure-0"));
        assertThrows(
                MissingArtifactException.class,
                () -> DurableBatches.on(node, "objects").snapshot("exposure-0"));
    }

    @Test
    void aBatchReadsThePublishedOutputOfAnother() throws Exception {
        var node = startAll();
        load(node);
        var batches = DurableBatches.on(node, "objects");
        var code = code(batches);
        var parent = parent(node, "close");
        parent.keep(List.of(code), List.of());
        parent.submit(
                "losses",
                new DurableBatch<>(0, 300, new Scenario(1), code, CREDITS, "results")
                        .reading(batches.freeze("positions", "positions")));
        awaitState(parent, "losses", State.SUCCEEDED);
        var losses = parent.publish("losses", parent.child("losses").output());
        parent.submit(
                "total",
                new DurableBatch<>(0, 1, new Total(losses.map()), code, CREDITS, "results-total").reading(losses));
        await("the total", () -> parent.child("total").state().terminal());
        assertNull(parent.child("total").error());
        assertEquals(
                new Batch.Value<>(0, 30 * 55_000L),
                node.memberMap("results-total").get(0L));
    }

    @Test
    void theValuesOfABatchArePublishedWithoutItsFailures() throws Exception {
        var node = startAll();
        var batches = DurableBatches.on(node, "objects");
        var code = batches.freezeCode(classes("partial.jar", Partial.class, Partial.Summary.class, Position.class));
        var parent = parent(node, "close");
        parent.keep(List.of(code), List.of());
        assertThrows(IllegalArgumentException.class, () -> parent.publishValues("x", "unknown"));
        parent.submit("some", new DurableBatch<>(0, 300, new Partial(false), code, CREDITS, "results"));
        awaitState(parent, "some", State.SUCCEEDED);
        assertEquals(60, parent.child("some").failed());
        assertEquals(1, parent.child("some").attempts());
        var failure = parent.failure("some");
        assertEquals(0, failure.index() % 5);
        assertEquals("No price for " + failure.index(), failure.message());
        assertNull(parent.failure("unknown"));
        var values = parent.publishValues("some", "some");
        assertEquals(240, values.entries());

        long amounts = 0;
        for (long i = 0; i < 300; i++) if (i % 5 > 1) amounts += i;
        parent.submit(
                "summary",
                new DurableBatch<>(0, 1, new Partial.Summary(values.map()), code, CREDITS, "results-summary")
                        .reading(values));
        await("the summary", () -> parent.child("summary").state().terminal());
        assertNull(parent.child("summary").error());
        assertEquals(
                new Batch.Value<>(0, "240 240 60 " + amounts + " 7"),
                node.memberMap("results-summary").get(0L));

        // Published once, whatever becomes of the batch.
        assertTrue(parent.forget("some"));
        node.memberMap("results").clear();
        assertEquals(values, parent(nodes.get(1), "close").publishValues("some", "some"));

        parent.submit("none", new DurableBatch<>(0, 10, new Partial(true), code, CREDITS, "results-none"));
        awaitState(parent, "none", State.SUCCEEDED);
        assertEquals(10, parent.child("none").failed());
        assertTrue(parent.failure("none").message().startsWith("No price for "));
        var nothing = parent.publishValues("none", "none");
        assertEquals(0, nothing.entries());
        assertEquals(nothing, parent.published("none"));
        assertEquals(nothing, parent.publishValues("none", "none"));
        parent.submit(
                "empty-summary",
                new DurableBatch<>(0, 1, new Partial.Summary("read"), code, CREDITS, parent.output("empty-summary")),
                Map.of("read", nothing));
        await("the summary", () -> parent.child("empty-summary").state().terminal());
        assertNull(parent.child("empty-summary").error());
        assertEquals(
                new Batch.Value<>(0, "0 0 0 0 null"),
                node.memberMap(parent.output("empty-summary")).get(0L));
        assertThrows(SecurityException.class, () -> {
            var stranger = parent(node, "other");
            stranger.keep(List.of(), List.of());
            stranger.publishValues("none", "none");
        });
    }

    @Test
    void theParentNamesWhatABatchReadsAndWhereItWrites() throws Exception {
        var node = startAll();
        load(node);
        var batches = DurableBatches.on(node, "objects");
        var code = batches.freezeCode(classes("two.jar", TwoDates.class, Position.class));
        var today = batches.freeze("today", "positions");
        node.<String, Position>memberMap("positions").put("p0", new Position("book", 7_000));
        var tomorrow = batches.freeze("tomorrow", "positions");
        assertEquals(today.map(), tomorrow.map());

        var parent = parent(node, "close");
        parent.keep(List.of(code), List.of());
        String output = parent.output("gap");
        assertTrue(output.startsWith("objects"), output);
        var batch = new DurableBatch<>(0, 1, new TwoDates("before", "after"), code, CREDITS, output);
        var sources = Map.of("before", today, "after", tomorrow, "same", today);
        assertTrue(parent.submit("gap", batch, sources).created());
        assertFalse(parent(nodes.get(1), "close").submit("gap", batch, sources).created());
        refused(
                JobRefusedException.Reason.CONFLICT,
                () -> parent.submit("gap", batch, Map.of("before", tomorrow, "after", today)));
        awaitState(parent, "gap", State.SUCCEEDED);
        assertEquals(new Batch.Value<>(0, 6_000L), node.memberMap(output).get(0L));
        assertEquals(1, parent.publishValues("gap", "gap").entries());

        // Only for the batch it is made for, and only for a parent.
        assertThrows(IllegalArgumentException.class, () -> parent.submit("other", batch, sources));
        assertThrows(IllegalArgumentException.class, () -> batches.submit("gap2", batch));
        var future = System.currentTimeMillis() + FUTURE;
        var deleted = new Catalog(node, "objects", batches.store()).clean(future);
        // The refused request left its plan. The batch still reads the snapshots.
        assertTrue(deleted.stream().allMatch(object -> object.startsWith("plan ")), deleted.toString());
    }

    @Test
    void aParentGoesOnWithoutAVoterThatLeft() throws Exception {
        var node = startAll();
        load(node);
        var batches = DurableBatches.on(node, "objects");
        var code = code(batches);
        var positions = batches.freeze("positions", "positions");
        var parent = parent(node, "close");
        parent.define(new byte[] {1});
        // The voters form their groups all together: none is lost before the first decision.
        parent.submit(
                "before",
                new DurableBatch<>(0, 20, new Scenario(1), code, CREDITS, parent.output("before")).reading(positions));
        awaitState(parent, "before", State.SUCCEEDED);
        TestCrash.crash(nodes.removeLast());
        awaitMembers();
        var batch = new DurableBatch<>(0, 300, new Scenario(1), code, CREDITS, "results").reading(positions);
        refused(JobRefusedException.Reason.UNAVAILABLE, () -> batches.submit("ordinary", batch));
        refused(
                JobRefusedException.Reason.UNAVAILABLE,
                () -> parent(node, "next").define(new byte[] {2}));
        await("another leader of the voters", () -> {
            try {
                return parent.submit("job", batch) != null;
            } catch (LegioException electing) {
                return false;
            }
        });
        awaitState(parent, "job", State.SUCCEEDED);
        assertEquals(300, parent.publishValues("job", "job").entries());

        // Not with a member that would lose what it confirms.
        start("C", config -> config.persistenceSync(PersistenceSync.INTERVAL));
        awaitCopies();
        var weak = assertThrows(LegioException.class, () -> parent.submit("weak", batch));
        assertTrue(weak.getMessage().contains("persistenceSync is not ALWAYS"), weak.getMessage());
        assertNull(parent.child("weak"));
    }

    @Test
    void theDefinitionOfAParentStaysOnDiskUntilItIsReleased() throws Exception {
        var node = startAll();
        byte[] definition = new byte[600_000];
        definition[500_000] = 1;
        var parent = parent(node, "close");
        String digest = parent.define(definition);
        assertEquals(digest, parent(nodes.get(1), "close").define(definition));
        var catalog = new Catalog(node, "objects", new ObjectStore(node, "objects"));
        assertEquals(List.of(), catalog.clean(System.currentTimeMillis() + FUTURE));

        nodes.forEach(TestCrash::crash);
        nodes.clear();
        startAll();
        var again = parent(nodes.get(2), "close");
        assertArrayEquals(definition, again.definition(digest));
        assertThrows(MissingArtifactException.class, () -> again.definition("0".repeat(64)));
        again.release();
        catalog = new Catalog(nodes.getFirst(), "objects", new ObjectStore(nodes.getFirst(), "objects"));
        assertEquals(List.of("definition " + digest), catalog.clean(System.currentTimeMillis() + FUTURE));
    }

    /// What the objects hold, apart from what a cleaning deletes.
    private static List<String> left(LegioNode node) {
        var left = new ArrayList<>(node.<String, byte[]>memberMap("objects").keySet());
        left.removeIf(key -> key.matches("(code|plan)/.*|snapshot/positions"));
        for (var map : node.clusterInfo().join().maps()) {
            if (map.name().matches("objects/(pages|outputs)/.*")
                    && !node.memberMap(map.name()).isEmpty()) left.add(map.name());
        }
        return left;
    }

    @Test
    void whatIsWrittenLateForAForgottenParentDoesNotStay() throws Exception {
        var node = startAll();
        load(node);
        var batches = DurableBatches.on(node, "objects");
        var calls = tmp.resolve("calls");
        var code = code(batches);
        var positions = batches.freeze("positions", "positions");
        var parent = parent(node, "close");
        assertNull(parent.registration());
        assertNull(parent.end());
        parent.define(new byte[] {1});
        var first = parent.registration();
        assertFalse(first.ending());
        assertEquals(1, first.definitions().size());
        var late = parent(nodes.get(1), "close").under(first.name());
        assertTrue(late.lasts());
        assertEquals(1, late.attempt("rows"));
        var published = late.publish("rows", "positions", 10);
        var batch = new DurableBatch<>(
                        0, 10, new Scenario(1, calls.toString(), 0), code, CREDITS, parent.output("late"))
                .reading(positions);

        var asked = parent.end();
        assertTrue(asked.ending() && !asked.over());
        assertEquals(asked, parent(nodes.get(2), "close").end(), "both ask the same");
        parent.reopen(asked);
        assertNull(parent.ended(asked), "given up meanwhile");
        assertNotEquals(asked, parent.end());
        assertNull(parent.ended(asked), "this one was asked later");
        assertEquals(2, late.attempt("rows"), "nothing was lost");
        var ended = parent.ended(parent.end());
        assertTrue(ended.over() && !late.lasts());
        assertEquals(ended, parent.end());
        assertEquals(ended, parent.ended(asked));
        parent.reopen(asked);
        assertEquals(ended, parent.registration(), "too late to go on");
        assertThrows(IllegalStateException.class, () -> parent.keep(List.of(), List.of()));
        for (int again = 0; again < 2; again++) {
            parent.erase("rows");
            parent.erase("unknown");
            node.memberMap("objects").put("asked/cut", "REMOVE".getBytes());
            parent.erase("cut"); // the last trace of a call stopped before its end
            parent.forgotten(ended);
        }
        assertEquals(List.of(), left(node));

        // Registered again or not, the former registration does not come back.
        for (int round = 0; round < 2; round++) {
            assertFalse(late.lasts());
            for (org.junit.jupiter.api.function.Executable write : List.<org.junit.jupiter.api.function.Executable>of(
                    () -> late.attempt("rows"),
                    () -> late.publish("rows", "positions", 10),
                    () -> late.expose(positions, "rows", key -> key),
                    () -> late.submit("late", batch),
                    () -> late.cancel("late"))) {
                assertThrows(IllegalStateException.class, write);
            }
            assertNull(node.jobs().status("late"));
            int known = left(node).size();
            assertEquals(round, known, () -> left(node).toString());
            if (round == 0) parent.keep(List.of(code), List.of());
        }
        assertNotEquals(first.name(), parent.registration().name());
        assertThrows(MissingArtifactException.class, () -> parent.rows(published));
        parent.forgotten(ended);
        assertNotNull(parent.registration(), "a call that comes late leaves the new one");
    }

    @Test
    void aRunningBatchIsErasedWithAllItWrites() throws Exception {
        var node = startAll();
        load(node);
        var batches = DurableBatches.on(node, "objects");
        var code = code(batches);
        var positions = batches.freeze("positions", "positions");
        var parent = parent(node, "close");
        for (int round = 0; round < 8; round++) {
            String id = "job-" + round;
            var calls = tmp.resolve(id);
            parent.submit(
                    id,
                    new DurableBatch<>(
                                    0,
                                    540,
                                    new Scenario(1, calls.toString(), Long.MAX_VALUE),
                                    code,
                                    CREDITS,
                                    parent.output(id))
                            .reading(positions));
            awaitCall(calls, 60L * round);
            parent(nodes.get(1), "close").erase(id);
            assertNull(node.jobs().status(id));
        }
        try {
            await("nothing left", () -> left(node).isEmpty());
        } catch (AssertionError timeout) {
            throw new AssertionError("Batch data left after erasure: " + left(node), timeout);
        }
        Thread.sleep(1_000);
        assertEquals(List.of(), left(node));
    }

    /// What a coordinator still running wrote after the pages and the output were erased.
    @Test
    void aLateCoordinatorOfAForgottenBatchUndoesItsWrites() throws Exception {
        var node = startAll();
        load(node);
        var batches = DurableBatches.on(node, "objects");
        var positions = batches.freeze("positions", "positions");
        var parent = parent(node, "close");
        parent.submit(
                "job",
                new DurableBatch<>(
                                0,
                                10,
                                new Scenario(1, tmp.resolve("calls").toString(), Long.MAX_VALUE),
                                code(batches),
                                CREDITS,
                                parent.output("job"))
                        .reading(positions));
        await("its end", () -> parent.child("job").state() == ClusterJobs.State.SUCCEEDED);
        var output = node.<Long, Object>memberMap(parent.output("job"));
        Catalog.undoLate(node, "objects", "job", parent.output("job"));
        assertEquals(10, output.size(), "a batch still known keeps everything");

        parent.erase("job");
        String pages = ObjectStore.pages("objects", "job");
        node.<String, byte[]>memberMap(pages).put("late", new byte[1]);
        output.put(1L, "late");
        node.memberMap("usual").put(1L, "kept");
        Catalog.undoLate(node, "objects", "job", "usual");
        assertEquals(1, output.size(), "the output of an application is not its own");
        Catalog.undoLate(node, "objects", "job", parent.output("job"));
        assertEquals(List.of(), left(node));
        assertEquals("kept", node.memberMap("usual").get(1L));
    }

    @Test
    void aForgottenParentLeavesACopyThatAnotherBatchReads() throws Exception {
        var node = startAll();
        load(node);
        var batches = DurableBatches.on(node, "objects");
        var parent = parent(node, "close");
        parent.keep(List.of(code(batches)), List.of());
        var read = parent.publish("read", "positions", 10);
        var alone = parent.publish("alone", "positions", 10);
        parent(nodes.get(1), "other").keep(List.of(), List.of(read));
        parent.forgotten(parent.ended(parent.end()));
        var store = new ObjectStore(node, "objects");
        assertNotNull(store.header(read.name()));
        store.check(read, (key, value) -> {});
        assertNull(store.header(alone.name()));
        assertNull(parent.registration());
    }

    @Test
    void aFailedBatchThatAParentCancelsDoesNotStartAgain() throws Exception {
        var node = startAll();
        var batches = DurableBatches.on(node, "objects");
        var code = batches.freezeCode(classes("doubled.jar", Doubled.class));
        var parent = ParentBatches.on(node, "objects", "close", "io.fginc.legio.sample");
        // It asks for a class that stays hidden, which fails the whole job.
        for (String id : List.of("settled", "left")) {
            parent.submit(
                    id, new DurableBatch<>(0, 20, new Shocks(new Doubled(true)), code, CREDITS, parent.output(id)));
            awaitState(parent, id, State.FAILED);
        }
        assertFalse(parent.cancel("settled"), "it failed first");
        assertEquals(State.FAILED, parent.child("settled").state());
        long attempts = parent.child("settled").attempts();

        nodes.forEach(TestCrash::crash);
        nodes.clear();
        node = startAll();
        var again = parent(node, "close");
        await("the other one", () -> again.child("left").attempts() > attempts);
        assertEquals(State.CANCELLED, again.child("settled").state());
        assertEquals(attempts, again.child("settled").attempts());
    }

    @Test
    void cleaningLeavesWhatAParentKeepsUntilItIsReleased() throws Exception {
        var node = startAll();
        load(node);
        var batches = DurableBatches.on(node, "objects");
        var code = code(batches);
        var positions = batches.freeze("positions", "positions");
        var catalog = new Catalog(node, "objects", new ObjectStore(node, "objects"));
        long future = System.currentTimeMillis() + FUTURE;

        var parent = parent(node, "close");
        parent.keep(List.of(code), List.of(positions));
        var report = parent.publish("report", new MapOutput("positions", 10));
        assertEquals(List.of("close"), ParentBatches.parents(nodes.get(1), "objects"));
        assertEquals(List.of(), catalog.clean(future));

        // The stop of every member changes nothing.
        nodes.forEach(TestCrash::crash);
        nodes.clear();
        node = startAll();
        catalog = new Catalog(node, "objects", new ObjectStore(node, "objects"));
        assertEquals(List.of(), catalog.clean(future));
        parent = parent(node, "close");
        assertEquals(report, parent.published("report"));

        // Two parents can keep the same object.
        var second = parent(node, "second");
        second.keep(List.of(code), List.of());
        parent.release();
        parent.release();
        var released = parent;
        assertThrows(IllegalStateException.class, () -> released.publish("late", new MapOutput("positions", 10)));
        assertEquals(List.of("second"), ParentBatches.parents(node, "objects"));
        assertEquals(List.of("snapshot parent/close/report", "snapshot positions"), catalog.clean(future));
        assertNull(parent.published("report"));
        second.release();
        assertEquals(List.of("code " + code.digest()), catalog.clean(future));
        assertTrue(node.memberMap("objects").isEmpty());
        assertThrows(MissingArtifactException.class, () -> second.keep(List.of(code), List.of()));
    }

    @Test
    void aParentThatRegistersDuringACleaningKeepsItsObjects() throws Exception {
        var node = startAll();
        load(node);
        var batches = DurableBatches.on(node, "objects");
        var code = code(batches);
        var positions = batches.freeze("positions", "positions");
        var parent = parent(nodes.get(1), "close");
        var store = new ObjectStore(node, "objects");
        long future = System.currentTimeMillis() + FUTURE;

        // It registers after the cleaning looked for parents, before it deletes anything.
        assertEquals(List.of(), store.clean(future, () -> {
            var seen = store.kept(null);
            assertEquals(Set.of(), seen);
            parent.keep(List.of(code), List.of(positions));
            return seen;
        }));
        store.check(positions, (key, value) -> {});
        assertNotNull(store.get(Plan.CODE, code.digest()));

        // It registers just before: the cleaning sees it, though it read older dates.
        parent.release();
        assertEquals(List.of(), store.clean(future, () -> {
            store.keep("close", Set.of("code/" + code.digest(), "snapshot/positions"), true);
            return store.kept(null);
        }));

        // Both at once, for real: either the object is there, or the parent was told.
        parent.release();
        for (int round = 0; round < 10; round++) {
            var snapshot = batches.freeze("round-" + round, "positions");
            var cleaning = CompletableFuture.runAsync(
                    () -> new Catalog(node, "objects", store).clean(System.currentTimeMillis() + FUTURE));
            Thread.sleep(round * 2L);
            boolean kept;
            try {
                parent.keep(List.of(), List.of(snapshot));
                kept = true;
            } catch (MissingArtifactException gone) {
                kept = false;
            }
            cleaning.join();
            if (kept) store.check(snapshot, (key, value) -> {});
            else assertNull(store.header(snapshot.name()));
            parent.release();
        }
    }

    @Test
    void theNumberOfFailedIndicesIsExactAfterTheStopOfEveryMember() throws Exception {
        var node = startAll();
        load(node);
        var batches = DurableBatches.on(node, "objects");
        var calls = tmp.resolve("calls");
        // Indices 250 to 255 throw. The last one waits, so that the others fail before the stop, unsaved.
        var function = new Failing(new Scenario(1, calls.toString(), 255), 250);
        var batch = new DurableBatch<>(0, 300, function, code(batches), CREDITS, "results")
                .reading(batches.freeze("positions", "positions"));
        parent(node, "close").submit("job", batch);
        awaitCall(calls, 255);
        assertEquals(0, parent(node, "close").child("job").failed());

        nodes.forEach(TestCrash::crash);
        nodes.clear();
        startAll();
        var parent = parent(nodes.get(2), "close");
        Files.createFile(Path.of(calls + ".open"));
        awaitState(parent, "job", State.SUCCEEDED);
        assertEquals(6, parent.child("job").failed(), "computed twice, counted once");

        // Its job disappears with the members, not the count.
        nodes.forEach(TestCrash::crash);
        nodes.clear();
        startAll();
        var child = parent(nodes.get(1), "close").child("job");
        assertNull(MemberContext.of(nodes.getFirst()).engine(DurableJobs.class).state("job"));
        assertEquals(State.SUCCEEDED, child.state());
        assertEquals(6, child.failed());
        assertEquals(300, child.saved());
        assertEquals(new MapOutput("results", 300), child.output());

        // An ordinary batch still succeeds with its failures.
        DurableBatches.on(nodes.getFirst(), "objects")
                .submit(
                        "ordinary",
                        new DurableBatch<>(0, 300, function, batch.code(), CREDITS, "results-ordinary")
                                .reading(batch.sources().getFirst()));
        assertEquals(
                ClusterJobs.State.SUCCEEDED,
                finished(nodes.getFirst(), "ordinary").state());
    }

    @Test
    void frozenCodeSeesOnlyThePackagesItsParentAdds() throws Exception {
        var node = startAll();
        var batches = DurableBatches.on(node, "objects");
        var code = batches.freezeCode(classes("doubled.jar", Doubled.class));
        String sample = "io.fginc.legio.sample";
        var batch = new DurableBatch<>(0, 20, new Shocks(new Doubled(false)), code, CREDITS, "results");

        for (var refusal : List.<org.junit.jupiter.api.function.Executable>of(
                () -> batches.submit("ordinary", batch),
                () -> parent(node, "close").submit("without", batch))) {
            var refused = assertThrows(IllegalArgumentException.class, refusal);
            assertTrue(refused.getMessage().contains("sample/Shock"), refused.getMessage());
        }
        var parent = ParentBatches.on(node, "objects", "close", sample);
        parent.submit("job", batch);
        await("the end", () -> parent.child("job").state().terminal());
        assertNull(parent.child("job").error());
        assertEquals(new Batch.Value<>(7, 14L), node.memberMap("results").get(7L));

        // One name, one package: what is below stays hidden, and stops the batch with its name.
        parent.submit("peek", new DurableBatch<>(0, 20, new Shocks(new Doubled(true)), code, CREDITS, "results-peek"));
        await("the end", () -> parent.child("peek").state().terminal());
        assertEquals(State.FAILED, parent.child("peek").state());
        assertTrue(
                parent.child("peek").error().contains("Hidden"),
                parent.child("peek").error());

        var loader = parent.loader(code);
        assertSame(Shock.class, loader.loadClass(Shock.class.getName()));
        assertSame(loader, loader.loadClass(Doubled.class.getName()).getClassLoader());
        var ordinary = parent(node, "close").loader(code);
        assertThrows(ClassNotFoundException.class, () -> ordinary.loadClass(Shock.class.getName()));

        for (String wrong : List.of("app.pricing", "java.util", "io.fginc.legio.*", "io.fginc.legio", "")) {
            assertThrows(IllegalArgumentException.class, () -> ParentBatches.on(node, "objects", "close", wrong));
        }
        // Code that brings its own copy of such a package is refused, not silently replaced.
        var bundled = batches.freezeCode(classes("bundled.jar", Doubled.class, Shock.class));
        assertThrows(IllegalArgumentException.class, () -> parent.loader(bundled));
        assertDoesNotThrow(() -> new CodeLoader(Map.of("io/fginc/legio/sample/Shock.class", new byte[0])));
    }

    @Test
    void thePackagesArePartOfTheDefinitionOnlyWhenThereAreSome() throws Exception {
        var batch = new DurableBatch<>(0, 10, new Scenario(1), new FrozenCode("0".repeat(64)), CREDITS, "results");
        var formats = new MemberContext.Formats(new java.util.TreeMap<>(), new java.util.TreeSet<>(), true);
        var plain = Plan.of(batch, new byte[] {1}, formats, null, List.of());
        var added = Plan.of(batch, new byte[] {1}, formats, null, List.of("io.fginc.legio.b", "io.fginc.legio.a"));
        assertEquals(
                List.of("io.fginc.legio.a", "io.fginc.legio.b"),
                Plan.decode(added.encode()).packages());
        assertEquals(List.of(), Plan.decode(plain.encode()).packages());
        // The bytes of an ordinary batch, whose digest its receipt already gave.
        assertEquals("e972ed772c136daa08ee89a3cfec448e9924a5d10afca4897929f38048ff59a7", Blobs.digest(plain.encode()));
    }
}
