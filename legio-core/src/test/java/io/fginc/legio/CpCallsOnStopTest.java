package io.fginc.legio;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

import io.fginc.legio.api.Codec;
import io.fginc.legio.api.LegioCountDownLatch;
import io.fginc.legio.api.LegioException;
import io.fginc.legio.api.LegioReference;
import io.fginc.legio.api.UnknownOutcomeException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.BooleanSupplier;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/**
 * What the CP calls in progress on a member get when it stops, on three real nodes in this JVM. Without a
 * majority nothing answers them any more, and the timers of the member stop with it.
 */
@Timeout(120)
class CpCallsOnStopTest {

    /** Long enough never to pass in a test. */
    private static final Duration LONG = Duration.ofHours(1);

    private final List<LegioNode> nodes = new CopyOnWriteArrayList<>();
    private final List<Thread> threads = new CopyOnWriteArrayList<>();
    private final String cluster = "cp-stop-" + UUID.randomUUID();

    @AfterEach
    void stopAll() {
        threads.forEach(Thread::interrupt);
        nodes.forEach(l -> l.node().crash());
    }

    @Test
    void theWaitsOfAMemberThatStopsEndWhileTheOthersGoOn() throws Exception {
        start();
        LegioNode holder = nodes.get(0);
        LegioNode leaving = nodes.get(1);
        long token = holder.cp().lock("l").lock();
        holder.cp().semaphore("s").init(1);
        holder.cp().semaphore("s").acquire();
        var waits = waits(leaving);

        leaving.shutdown();

        assertEnded(waits);
        assertEquals(token, holder.cp().lock("l").getFence());
        holder.cp().lock("l").unlock();
        holder.cp().semaphore("s").release();
        // nobody took the place of the callers that are gone
        assertTrue(nodes.get(2).cp().lock("l").tryLock(Duration.ofSeconds(20)) > token);
        assertTrue(nodes.get(2).cp().semaphore("s").tryAcquire(Duration.ofSeconds(20)));
    }

    @Test
    void theWaitsOfAMemberThatStopsWithoutAMajorityEndToo() throws Exception {
        start();
        LegioNode leaving = nodes.get(1);
        nodes.get(0).cp().lock("l").lock();
        nodes.get(0).cp().semaphore("s").init(1);
        nodes.get(0).cp().semaphore("s").acquire();
        var waits = waits(leaving);

        nodes.get(0).node().crash();
        nodes.get(2).node().crash();
        leaving.shutdown();

        assertEnded(waits);
    }

    @Test
    void everyCallOfAMemberThatStopsWithoutAMajorityEndsToo() throws Exception {
        start();
        LegioNode leaving = nodes.get(1);
        assertTrue(leaving.cp().lock("mine").tryLock(Duration.ofSeconds(20)) > 0); // its session is open
        leaving.cp().semaphore("s").init(3);
        leaving.cp().semaphore("s").acquire();
        FencedLock mine = leaving.cp().lock("mine");
        CpSemaphore semaphore = leaving.cp().semaphore("s");
        CpAtomicLong counter = leaving.cp().atomicLong("n");
        LegioReference<String> reference = leaving.cp().atomicReference("r", Codec.TEXT);
        LegioCountDownLatch latch = leaving.cp().countDownLatch("c");
        CpMap<String, String> map = leaving.cp().map("m");

        var reads = new LinkedHashMap<String, Callable<Object>>();
        reads.put("counter get", counter::get);
        reads.put("counter getAsync", () -> counter.getAsync().get());
        reads.put("counter alterAndGet", () -> counter.alterAndGet(v -> v + 1)); // its read comes first
        reads.put("isLocked", mine::isLocked);
        reads.put("availablePermits", semaphore::availablePermits);
        reads.put("latch getCount", latch::getCount);
        reads.put("latch await", () -> latch.await(Duration.ofMinutes(5)));
        reads.put("reference get", reference::get);
        reads.put("map get", () -> map.get("k"));
        reads.put("map size", map::size);
        reads.put(
                "transaction that reads",
                () -> map.transactAndGet(tx -> {
                    tx.put("k", tx.get("k") + "+");
                    return 1;
                }));
        // what they take or give back goes with the session
        reads.put("tryLock", () -> leaving.cp().lock("other").tryLock(Duration.ZERO));
        reads.put("drainPermits", semaphore::drainPermits);
        reads.put("release", done(semaphore::release));

        var changes = new LinkedHashMap<String, Callable<Object>>();
        changes.put("counter incrementAndGet", counter::incrementAndGet);
        changes.put("counter set", done(() -> counter.set(5)));
        changes.put(
                "counter incrementAndGetAsync",
                () -> counter.incrementAndGetAsync().get());
        changes.put("semaphore init", () -> leaving.cp().semaphore("t").init(1));
        changes.put("increasePermits", done(() -> semaphore.increasePermits(1)));
        changes.put("latch trySetCount", () -> latch.trySetCount(2));
        changes.put("reference set", done(() -> reference.set("v")));
        changes.put("reference compareAndSet", () -> reference.compareAndSet(null, "v"));
        changes.put("map put", () -> map.put("k", "v"));
        changes.put("map compareAndSet", () -> map.compareAndSet("k", null, "v"));
        changes.put("transaction that writes", done(() -> map.transact(tx -> tx.put("k", "v"))));

        nodes.get(0).node().crash();
        nodes.get(2).node().crash();
        var reading = new LinkedHashMap<String, CompletableFuture<Object>>();
        reads.forEach((what, call) -> reading.put(what, waiting(call)));
        var changing = new LinkedHashMap<String, CompletableFuture<Object>>();
        changes.forEach((what, call) -> changing.put(what, waiting(call)));
        Thread.sleep(1000); // on their way, long before their own limit
        assertEquals(List.of(), done(reading), "ended before the stop");
        assertEquals(List.of(), done(changing), "ended before the stop");

        long start = System.nanoTime();
        leaving.shutdown();
        assertTrue(System.nanoTime() - start < TimeUnit.SECONDS.toNanos(8), "no call holds the stop back");

        assertEnded(reading, LegioException.class);
        assertEnded(changing, UnknownOutcomeException.class);

        // Nothing is sent any more: known to have changed nothing.
        var later = new LinkedHashMap<String, CompletableFuture<Object>>();
        reads.forEach((what, call) -> later.put(what, waiting(call)));
        changes.forEach((what, call) -> later.put(what, waiting(call)));
        later.remove("tryLock"); // these two ask for a new handle, which is refused
        later.remove("semaphore init");
        assertEnded(later, LegioException.class);
    }

    private static Callable<Object> done(Runnable call) {
        return () -> {
            call.run();
            return "an answer";
        };
    }

    private static List<String> done(Map<String, CompletableFuture<Object>> calls) {
        return calls.entrySet().stream()
                .filter(e -> e.getValue().isDone())
                .map(Map.Entry::getKey)
                .toList();
    }

    /** Every call failed, or fails soon, with this very class: a plain {@link LegioException} says that the outcome is known. */
    private static void assertEnded(
            Map<String, CompletableFuture<Object>> calls, Class<? extends LegioException> failure) {
        var wrong = new ArrayList<String>();
        long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(3); // for all of them
        calls.forEach((what, call) -> {
            try {
                wrong.add(what + " gave " + call.get(Math.max(0, end - System.nanoTime()), TimeUnit.NANOSECONDS));
            } catch (ExecutionException e) {
                Throwable cause = e.getCause() instanceof ExecutionException async ? async.getCause() : e.getCause();
                boolean unknown = cause instanceof UnknownOutcomeException;
                if (!(cause instanceof LegioException) || unknown != (failure == UnknownOutcomeException.class)) {
                    wrong.add(what + " threw " + cause);
                }
            } catch (TimeoutException e) {
                wrong.add(what + " still waits");
            } catch (InterruptedException e) {
                throw new AssertionError(e);
            }
        });
        assertEquals(List.of(), wrong);
    }

    private static void assertEnded(Map<String, CompletableFuture<Object>> waits) throws InterruptedException {
        var hanging = new ArrayList<String>();
        waits.forEach((what, wait) -> {
            try {
                fail(what + " gave " + wait.get(20, TimeUnit.SECONDS));
            } catch (ExecutionException e) {
                assertInstanceOf(LegioException.class, e.getCause(), what);
            } catch (TimeoutException e) {
                hanging.add(what);
            } catch (InterruptedException e) {
                throw new AssertionError(e);
            }
        });
        assertEquals(List.of(), hanging, "still waiting on a stopped member");
    }

    /** Every kind of wait, in progress on {@code node}. */
    private Map<String, CompletableFuture<Object>> waits(LegioNode node) throws Exception {
        FencedLock lock = node.cp().lock("l");
        CpSemaphore semaphore = node.cp().semaphore("s");
        var waits = new LinkedHashMap<String, CompletableFuture<Object>>();
        waits.put("lock", waiting(lock::lock));
        waits.put("lockInterruptibly", waiting(lock::lockInterruptibly));
        waits.put("tryLock", waiting(() -> lock.tryLock(LONG)));
        waits.put("acquire", waiting(() -> {
            semaphore.acquire();
            return true;
        }));
        waits.put("tryAcquire", waiting(() -> semaphore.tryAcquire(LONG)));
        await("the callers wait", () -> threads.stream().allMatch(t -> t.getState() == Thread.State.WAITING));
        Thread.sleep(500); // queued in the group by now
        waits.forEach((what, wait) -> assertTrue(!wait.isDone(), what));
        return waits;
    }

    private CompletableFuture<Object> waiting(Callable<Object> call) {
        var result = new CompletableFuture<Object>();
        threads.add(Thread.ofPlatform().daemon().start(() -> {
            try {
                result.complete(call.call());
            } catch (Throwable e) {
                result.completeExceptionally(e);
            }
        }));
        return result;
    }

    private void start() {
        int[] ports = TestPorts.free(3);
        for (int port : ports) {
            LegioConfig.Builder builder = LegioConfig.builder()
                    .clusterName(cluster)
                    .bindAddress("127.0.0.1")
                    .publicAddress("127.0.0.1")
                    .persistIdentity(false)
                    .port(port)
                    .portAutoIncrement(false)
                    .multicast(false)
                    .banner(false)
                    .probeInterval(Duration.ofMillis(100))
                    .probeTimeout(Duration.ofMillis(50))
                    .suspicionTimeout(Duration.ofMillis(1000))
                    .syncInterval(Duration.ofMillis(300))
                    .callTimeout(Duration.ofMillis(1500))
                    .operationTimeout(Duration.ofSeconds(10))
                    .cpMemberCount(3);
            for (int seed : ports) {
                builder.seeds("127.0.0.1:" + seed);
            }
            nodes.add(LegioNode.start(builder.build()));
        }
        await("three members", () -> nodes.stream().allMatch(n -> n.members().size() == 3));
        await(
                "a leader",
                () -> nodes.stream()
                        .allMatch(n -> n.cp().groups().stream()
                                .anyMatch(g -> g.name().equals("cp-structures") && g.leader() != null)));
    }

    private static void await(String what, BooleanSupplier condition) {
        long deadline = System.nanoTime() + Duration.ofSeconds(30).toNanos();
        while (!condition.getAsBoolean()) {
            if (System.nanoTime() > deadline) {
                fail("Timed out waiting for " + what);
            }
            try {
                Thread.sleep(20);
            } catch (InterruptedException e) {
                throw new AssertionError(e);
            }
        }
    }
}
