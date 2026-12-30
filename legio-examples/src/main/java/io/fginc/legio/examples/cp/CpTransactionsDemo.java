package io.fginc.legio.examples.cp;

import io.fginc.legio.CpConflictException;
import io.fginc.legio.CpGroupInfo;
import io.fginc.legio.CpMap;
import io.fginc.legio.LegioNode;
import io.fginc.legio.Member;
import io.fginc.legio.api.LegioException;
import io.fginc.legio.examples.Await;
import io.fginc.legio.examples.ChildNode;
import io.fginc.legio.examples.DemoCluster;
import io.fginc.legio.examples.DemoOutput;
import io.fginc.legio.examples.Demos;
import io.fginc.legio.examples.Expect;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Bank transfers in a CP map: two members open the accounts together, then clients on both move money between accounts with multi-key
 * transactions, without a pause, while the Raft leader of the maps is killed; the total stays exact.
 *
 * <p>Five nodes. The three CP members, which keep the maps with Raft, each run in a JVM of their own
 * so that the leader can be killed with {@code kill -9}; nodes 4 and 5, in this JVM, hold no copy and
 * send every operation to the leader. Each transfer reads two balances and a counter, then writes the
 * three in one transaction: it applies whole, only if none of them changed meanwhile, or runs again.
 *
 * <p>What you should see: each account opened by one of the two members, which both tried; four clients
 * transferring; the leader killed; the transfers stalled for
 * about one election (1 to 2 seconds), then going on through the new leader; at the end, the total
 * of the accounts exactly what it was, and the counter equal to the transfers acknowledged.
 *
 * <p>Run it: {@code ./gradlew demo -Pdemo=cp-transactions}.
 */
public final class CpTransactionsDemo {

    private static final int ACCOUNTS = 10;
    private static final long BALANCE = 1_000;
    private static final String COUNT = "transfers";
    private static final int CLIENTS = 4;

    private CpTransactionsDemo() {}

    public static void main(String[] args) throws Exception {
        Demos.main("cp-transactions");
    }

    /** What the clients did, and the longest time a transfer took. */
    private static final class Tally {
        final AtomicInteger committed = new AtomicInteger();
        final AtomicInteger unknown = new AtomicInteger();
        final AtomicInteger conflicts = new AtomicInteger();
        final AtomicLong longest = new AtomicLong();
    }

    public static void run(DemoOutput out) throws Exception {
        Map<String, String> cpEnv = Map.of("LEGIO_CP_MEMBERS", "3");
        try (DemoCluster cluster = DemoCluster.withSlots(5)) {
            List<ChildNode> cp = new ArrayList<>();
            for (int slot = 0; slot < 3; slot++) {
                cp.add(cluster.startInChildJvm(slot, cpEnv));
            }
            LegioNode node4 = cluster.start(3, c -> c.cpMemberCount(3));
            LegioNode node5 = cluster.start(4, c -> c.cpMemberCount(3));
            cluster.awaitMembers(5, node4, node5);

            out.step("3 CP members (other JVMs) and 2 other members; nodes 4 and 5 both open " + ACCOUNTS
                    + " accounts with putIfAbsent");
            CpMap<String, Long> accounts = node4.cp().map("accounts");
            accounts.set(COUNT, 0L); // set, not put: the previous value is of no use
            AtomicInteger openedBy5 = new AtomicInteger();
            Thread second = Thread.ofPlatform()
                    .name("opener")
                    .start(() -> openedBy5.set(open(node5.cp().map("accounts"), true)));
            int openedBy4 = open(accounts, false);
            second.join();
            out.printf("opened by node 4: %d, by node 5: %d", openedBy4, openedBy5.get());
            Expect.that(openedBy4 + openedBy5.get() == ACCOUNTS, "each account opened once");
            long total = total(accounts);
            out.printf("%d accounts of %d: total %d", ACCOUNTS, BALANCE, total);
            Expect.that(total == ACCOUNTS * BALANCE, "every account opened");

            out.step(CLIENTS + " clients on nodes 4 and 5 transfer money, without a pause");
            Tally tally = new Tally();
            AtomicBoolean stop = new AtomicBoolean();
            List<Thread> clients = new ArrayList<>();
            for (int c = 0; c < CLIENTS; c++) {
                CpMap<String, Long> map = (c % 2 == 0 ? node4 : node5).cp().map("accounts");
                Random random = new Random(c);
                clients.add(Thread.ofPlatform().name("client-" + c).start(() -> transfers(map, random, stop, tally)));
            }
            Thread.sleep(1_500);
            int before = tally.committed.get();
            out.printf("%d transfers committed so far", before);

            Member leader = Await.value("the leader of the maps", () -> leaderOfMaps(node4));
            ChildNode victim = cp.stream().filter(n -> n.is(leader)).findFirst().orElseThrow();
            out.step("kill -9 the Raft leader " + leader.host() + ":" + leader.port() + " while the clients transfer");
            victim.kill();
            int atKill = tally.committed.get();
            Thread.sleep(5_000);
            stop.set(true);
            for (Thread t : clients) {
                t.join();
            }
            int after = tally.committed.get() - atKill;
            Member next = Await.value("a new leader", () -> {
                Member m = leaderOfMaps(node4);
                return m != null && !m.equals(leader) ? m : null;
            });
            out.printf(
                    "new leader %s:%d; %d transfers committed after the kill; longest transfer %d ms",
                    next.host(), next.port(), after, tally.longest.get());
            out.printf(
                    "transactions run again after a conflict: %d; outcome unknown (no answer in time): %d",
                    tally.conflicts.get(), tally.unknown.get());
            Expect.that(after > 0, "transfers go on through the new leader");

            out.step("the accounts, read in one transaction");
            long[] balances = new long[ACCOUNTS];
            long count = accounts.transactAndGet(tx -> {
                for (int i = 0; i < ACCOUNTS; i++) {
                    balances[i] = tx.get("acc" + i);
                }
                return tx.get(COUNT);
            });
            long sum = 0;
            StringBuilder line = new StringBuilder();
            for (long b : balances) {
                sum += b;
                line.append(b).append(' ');
            }
            out.printf("balances: %s", line.toString().strip());
            out.printf(
                    "total %d (expected %d); counter %d, transfers acknowledged %d",
                    sum, ACCOUNTS * BALANCE, count, tally.committed.get());
            Expect.that(sum == ACCOUNTS * BALANCE, "the total is exact");
            Expect.that(
                    count >= tally.committed.get() && count <= tally.committed.get() + tally.unknown.get(),
                    "every acknowledged transfer applied once");
        }
    }

    /** Opens the accounts that are not open yet, from either end; returns how many this member opened. */
    private static int open(CpMap<String, Long> accounts, boolean backwards) {
        int opened = 0;
        for (int i = 0; i < ACCOUNTS; i++) {
            if (accounts.putIfAbsent("acc" + (backwards ? ACCOUNTS - 1 - i : i), BALANCE) == null) {
                opened++;
            }
        }
        return opened;
    }

    /** Random transfers until {@code stop}. */
    private static void transfers(CpMap<String, Long> accounts, Random random, AtomicBoolean stop, Tally tally) {
        while (!stop.get()) {
            String from = "acc" + random.nextInt(ACCOUNTS);
            String to = "acc" + random.nextInt(ACCOUNTS);
            long amount = 1 + random.nextInt(100);
            AtomicInteger runs = new AtomicInteger();
            long start = System.nanoTime();
            try {
                accounts.transact(tx -> {
                    runs.incrementAndGet();
                    long balance = tx.get(from);
                    if (balance >= amount) {
                        tx.put(from, balance - amount);
                        tx.put(to, tx.get(to) + amount);
                    }
                    tx.put(COUNT, tx.get(COUNT) + 1);
                });
                tally.committed.incrementAndGet();
            } catch (CpConflictException e) {
                // Applied nowhere: the transfer is dropped.
            } catch (LegioException e) {
                tally.unknown.incrementAndGet();
            }
            tally.conflicts.addAndGet(runs.get() - 1);
            tally.longest.accumulateAndGet((System.nanoTime() - start) / 1_000_000, Math::max);
        }
    }

    private static long total(CpMap<String, Long> accounts) {
        return accounts.transactAndGet(tx -> {
            long sum = 0;
            for (int i = 0; i < ACCOUNTS; i++) {
                sum += tx.get("acc" + i);
            }
            return sum;
        });
    }

    private static Member leaderOfMaps(LegioNode node) {
        return node.cp().groups().stream()
                .filter(g -> g.name().equals("legio.cp.maps"))
                .map(CpGroupInfo::leader)
                .filter(m -> m != null)
                .findFirst()
                .orElse(null);
    }
}
