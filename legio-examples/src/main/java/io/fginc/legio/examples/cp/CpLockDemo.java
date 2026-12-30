package io.fginc.legio.examples.cp;

import io.fginc.legio.CpSnapshot;
import io.fginc.legio.FencedLock;
import io.fginc.legio.LegioConfig;
import io.fginc.legio.LegioNode;
import io.fginc.legio.Member;
import io.fginc.legio.examples.Await;
import io.fginc.legio.examples.ChildNode;
import io.fginc.legio.examples.DemoCluster;
import io.fginc.legio.examples.DemoOutput;
import io.fginc.legio.examples.Demos;
import io.fginc.legio.examples.Expect;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.function.UnaryOperator;

/**
 * A fenced lock guarding a storage: two members contend for it, the holder dies, the other gets it
 * with a higher fencing token, and the storage refuses a late write that carries the old token.
 *
 * <p>Four nodes: three CP members in this JVM, which keep the lock with Raft, and node 4 in a JVM of
 * its own, which takes the lock first. The storage stands for any external resource (a database, a
 * file); it remembers the highest token it has seen and refuses a write with a lower one. Node 4 is
 * killed with {@code kill -9} while it holds the lock: its CP session stops renewing, expires after
 * its TTL (3 seconds here, {@code cpSessionTtl}), and the lock is free. The write node 4 had sent
 * before dying, delayed in the network, then reaches the storage with the old token.
 *
 * <p>What you should see: node 4 takes the lock with a token; node 1 cannot take it at once; after
 * the kill, node 1 takes it about one TTL later, with a higher token; its write is accepted, node 4's
 * late write refused. Node 1 then sees its token and its two nested acquisitions, while a task of node 2
 * that waits for the lock is cancelled and leaves the queue.
 *
 * <p>Run it: {@code ./gradlew demo -Pdemo=cp-lock}.
 */
public final class CpLockDemo {

    private static final Duration TTL = Duration.ofSeconds(3);

    private CpLockDemo() {}

    public static void main(String[] args) throws Exception {
        Demos.main("cp-lock");
    }

    /** The guarded resource: refuses a write whose token is below the highest it has seen. */
    private static final class FencedStorage {
        private long highest;
        private final List<String> rows = new ArrayList<>();

        synchronized boolean write(String row, long token) {
            if (token < highest) {
                return false;
            }
            highest = token;
            rows.add(row);
            return true;
        }

        synchronized List<String> rows() {
            return List.copyOf(rows);
        }
    }

    /** Requests in the queue of the lock, as the leader of its group sees them; -1 while it does not answer. */
    private static int waiting(LegioNode node) {
        return node.cp().observe(true).join().samples().stream()
                .flatMap(sample -> sample.groups().stream())
                .flatMap(group -> group.locks().stream())
                .filter(held -> held.name().equals("storage"))
                .mapToInt(CpSnapshot.HeldLock::waiting)
                .findFirst()
                .orElse(-1);
    }

    public static void run(DemoOutput out) throws Exception {
        UnaryOperator<LegioConfig.Builder> cp = c -> c.cpMemberCount(3).cpSessionTtl(TTL);
        try (DemoCluster cluster = DemoCluster.withSlots(4)) {
            LegioNode node1 = cluster.start(0, cp);
            LegioNode node2 = cluster.start(1, cp);
            LegioNode node3 = cluster.start(2, cp);
            ChildNode node4 = cluster.startInChildJvm(
                    3, Map.of("LEGIO_CP_MEMBERS", "3", "LEGIO_CP_SESSION_TTL_MS", Long.toString(TTL.toMillis())));
            cluster.awaitMembers(4, node1, node2, node3);
            Await.until(
                    "a leader of the group of the locks",
                    () -> node1.cp().groups().stream()
                            .anyMatch(g -> g.name().equals("cp-structures") && g.leader() != null));
            Member member4 =
                    node1.members().stream().filter(node4::is).findFirst().orElseThrow();
            FencedStorage storage = new FencedStorage();
            FencedLock lock = node1.cp().lock("storage");

            out.step("node 4 (another JVM) takes the lock and writes with its token");
            long token4 = node1.executor()
                    .submitToMember(
                            member4, ctx -> ctx.legio().cp().lock("storage").lock())
                    .join();
            boolean first = storage.write("order 1, written by node 4", token4);
            out.printf("node 4 holds the lock, token %d; storage accepts its write: %s", token4, first);
            Expect.that(token4 > 0 && first, "node 4 gets a token and writes");

            out.step("node 1 tries the lock");
            long none = lock.tryLock(Duration.ZERO);
            out.printf(
                    "tryLock(0) on node 1: %s (held: %s)",
                    none == FencedLock.INVALID_FENCE ? "refused" : none, lock.isLocked());
            Expect.that(none == FencedLock.INVALID_FENCE, "node 1 cannot take a held lock");

            out.step("kill -9 node 4 while it holds the lock; node 1 waits for it");
            node4.kill();
            long killed = System.nanoTime();
            long token1 = lock.lock();
            long waited = (System.nanoTime() - killed) / 1_000_000;
            out.printf(
                    "node 1 holds the lock %d ms after the kill (session TTL %d ms), token %d > %d",
                    waited, TTL.toMillis(), token1, token4);
            Expect.that(token1 > token4, "the next owner's token is higher");

            out.step("node 1 writes; node 4's write, delayed in the network, arrives with the old token");
            boolean accepted = storage.write("order 1, rewritten by node 1", token1);
            boolean late = storage.write("order 1, late write of node 4", token4);
            out.printf("node 1's write (token %d): %s", token1, accepted ? "accepted" : "refused");
            out.printf("node 4's late write (token %d): %s", token4, late ? "accepted" : "refused");
            out.printf("storage: %s", storage.rows());
            Expect.that(accepted && !late, "the storage refuses the old token");

            out.step("node 1 takes the lock a second time and looks at what it holds");
            lock.lock();
            out.printf(
                    "held by this thread: %s, %d times, token %d",
                    lock.isLockedByCurrentThread(), lock.getLockCount(), lock.getFence());
            Expect.that(lock.getLockCount() == 2 && lock.getFence() == token1, "a nested acquisition, the same token");

            out.step("a task of node 2 waits for the lock, then is cancelled");
            CompletableFuture<String> task = new CompletableFuture<>();
            Thread waiter = Thread.ofVirtual().start(() -> {
                FencedLock onNode2 = node2.cp().lock("storage");
                try {
                    long token2 = onNode2.lockInterruptibly();
                    onNode2.unlock();
                    task.complete("got token " + token2);
                } catch (InterruptedException e) {
                    task.complete("cancelled, holds the lock: " + onNode2.isLockedByCurrentThread());
                }
            });
            Await.until("node 2 in the queue", () -> waiting(node1) == 1);
            waiter.interrupt();
            String outcome = task.get(10, TimeUnit.SECONDS);
            Await.until("node 2 out of the queue", () -> waiting(node1) == 0);
            out.printf("node 2: %s; still held by node 1: %s", outcome, lock.isLockedByCurrentThread());
            Expect.that(outcome.equals("cancelled, holds the lock: false"), "a cancelled wait takes nothing");
            lock.unlock();
            lock.unlock();
            Expect.that(!lock.isLocked(), "the lock is free after unlock");
        }
    }
}
