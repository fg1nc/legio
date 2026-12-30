package io.fginc.legio;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

import io.fginc.legio.api.LegioException;
import java.time.Duration;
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

/** What the threads that wait for a lock or permits get when their member stops, on three real nodes in this JVM. */
@Timeout(120)
class CpWaitsOnStopTest {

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
        long before = System.nanoTime();
        leaving.shutdown();
        System.out.println("shutdown " + (System.nanoTime() - before) / 1_000_000 + " ms");

        assertEnded(waits);
    }

    private static void assertEnded(Map<String, CompletableFuture<Object>> waits) throws InterruptedException {
        var hanging = new java.util.ArrayList<String>();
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
        await("a leader", () -> nodes.stream()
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
