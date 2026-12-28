package io.fginc.legio;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.api.LegioException;
import io.fginc.legio.cp.CpMaps;
import io.fginc.legio.internal.serial.DefaultSerializer;
import io.fginc.legio.internal.time.ThreadScheduler;
import io.fginc.legio.raft.InstantRaftGroup;
import java.time.Duration;
import java.util.AbstractSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

/**
 * The CP map client over an in-memory group that applies each command at once: single-key
 * operations, optimistic transactions with conflicts and retries, idempotent resubmits.
 */
class CpMapTest {

    private final ThreadScheduler scheduler = new ThreadScheduler();
    private final InstantRaftGroup group = new InstantRaftGroup(CpMaps.GROUP, CpMaps.stateMachine());
    private final AtomicLong ids = new AtomicLong();
    private final CpMaps maps =
            new CpMaps(group, scheduler, Duration.ofSeconds(5), () -> "tx-" + ids.incrementAndGet());
    private final CpMap<String, Long> accounts =
            new io.fginc.legio.cp.TransactionalMap<>("accounts", maps, DefaultSerializer.withDefaults());

    @AfterEach
    void close() {
        scheduler.close();
    }

    @Test
    void singleKeyOperations() {
        assertNull(accounts.get("a"));
        assertFalse(accounts.containsKey("a"));
        assertNull(accounts.put("a", 1L));
        assertEquals(1L, accounts.put("a", 2L));
        assertEquals(2L, accounts.get("a"));
        assertTrue(accounts.containsKey("a"));
        assertFalse(accounts.compareAndSet("a", 1L, 5L));
        assertTrue(accounts.compareAndSet("a", 2L, 5L));
        assertEquals(5L, accounts.get("a"));
        assertTrue(accounts.compareAndSet("b", null, 7L), "null expected: absent");
        assertFalse(accounts.compareAndSet("b", null, 8L));
        assertTrue(accounts.compareAndSet("b", 7L, null), "null value: remove");
        assertFalse(accounts.containsKey("b"));
        accounts.put("c", 3L);
        assertEquals(2, accounts.size());
        assertEquals(Set.of("a", "c"), accounts.keySet());
        assertEquals(5L, accounts.remove("a"));
        assertNull(accounts.remove("a"));
        assertEquals(1, accounts.size());
        assertThrows(NullPointerException.class, () -> accounts.put("x", null));
        assertThrows(NullPointerException.class, () -> accounts.get(null));
    }

    @Test
    void aTransactionMovesMoneyAtomically() {
        accounts.put("a", 100L);
        accounts.put("b", 0L);
        accounts.transact(tx -> {
            long a = tx.get("a");
            tx.put("a", a - 10);
            tx.put("b", tx.get("b") + 10);
        });
        assertEquals(90L, accounts.get("a"));
        assertEquals(10L, accounts.get("b"));
    }

    @Test
    void aConflictingTransactionRunsAgainOnFreshValues() {
        accounts.put("n", 0L);
        AtomicInteger runs = new AtomicInteger();
        group.beforeNextSubmit(() -> accounts.put("n", 100L));
        long seen = accounts.transactAndGet(tx -> {
            runs.incrementAndGet();
            long n = tx.get("n");
            tx.put("n", n + 1);
            return n;
        });
        assertEquals(2, runs.get(), "the first attempt conflicted with the concurrent put");
        assertEquals(100L, seen);
        assertEquals(101L, accounts.get("n"), "no lost update");
    }

    @Test
    void aTransactionThatKeepsConflictingGivesUp() {
        accounts.put("n", 0L);
        AtomicInteger runs = new AtomicInteger();
        CpConflictException e = assertThrows(
                CpConflictException.class,
                () -> accounts.transactAndGet(3, tx -> {
                    runs.incrementAndGet();
                    long n = tx.get("n");
                    group.beforeNextSubmit(() -> accounts.put("n", n + 1000));
                    tx.put("n", n + 1);
                    return null;
                }));
        assertEquals(3, e.attempts());
        assertEquals(3, runs.get());
        assertEquals(3000L, accounts.get("n"), "only the concurrent puts applied");
    }

    @Test
    void blindWritesNeverConflict() {
        group.beforeNextSubmit(() -> accounts.put("x", 1L));
        accounts.transact(tx -> {
            tx.put("x", 2L);
            tx.put("y", 2L);
        });
        assertEquals(2L, accounts.get("x"));
        assertEquals(2L, accounts.get("y"));
    }

    @Test
    void getAllKeepsBalancesWithTheirKeysWhenIterationOrderChanges() {
        accounts.put("a", 100L);
        accounts.put("b", 20L);
        Set<String> keys = new AbstractSet<>() {
            private boolean reverse;

            @Override
            public Iterator<String> iterator() {
                reverse = !reverse;
                return (reverse ? List.of("a", "b") : List.of("b", "a")).iterator();
            }

            @Override
            public int size() {
                return 2;
            }
        };
        Map<String, Long> balances = accounts.transactAndGet(tx -> tx.getAll(keys));
        assertEquals(Map.of("a", 100L, "b", 20L), balances);
    }

    @Test
    void readsSeeTheTransactionsOwnWrites() {
        accounts.put("a", 1L);
        Map<String, Long> seen = accounts.transactAndGet(tx -> {
            tx.put("a", 2L);
            tx.remove("b");
            tx.put("c", 3L);
            return tx.getAll(List.of("a", "b", "c", "d"));
        });
        assertEquals(Map.of("a", 2L, "c", 3L), seen);
    }

    @Test
    void anExceptionAbortsTheTransaction() {
        accounts.put("a", 1L);
        int before = group.submits();
        assertThrows(
                IllegalStateException.class,
                () -> accounts.transact(tx -> {
                    tx.put("a", 2L);
                    throw new IllegalStateException("abort");
                }));
        assertEquals(before, group.submits(), "nothing submitted");
        assertEquals(1L, accounts.get("a"));
    }

    @Test
    void aReadOnlyTransactionNeedsNoLogEntry() {
        accounts.put("a", 1L);
        accounts.put("b", 2L);
        int before = group.submits();
        long sum = accounts.transactAndGet(tx -> tx.get("a") + tx.get("b"));
        assertEquals(3L, sum);
        assertEquals(before, group.submits());
    }

    @Test
    void aTransactionSpansMaps() {
        CpMap<String, String> orders =
                new io.fginc.legio.cp.TransactionalMap<>("orders", maps, DefaultSerializer.withDefaults());
        accounts.put("stock", 2L);
        orders.put("o0", "done");
        for (int i = 1; i <= 3; i++) {
            String order = "o" + i;
            boolean placed = accounts.transactAndGet(tx -> {
                long stock = tx.get("stock");
                if (stock == 0) {
                    return false;
                }
                tx.put("stock", stock - 1);
                tx.on(orders).put(order, "placed");
                return true;
            });
            assertEquals(i <= 2, placed, order);
        }
        assertEquals(0L, accounts.get("stock"));
        assertEquals(Set.of("o0", "o1", "o2"), orders.keySet());
    }

    @Test
    void aWriteWhoseAnswerIsLostIsAppliedOnce() {
        accounts.put("n", 0L);
        group.loseAnswers(2);
        accounts.transact(tx -> tx.put("n", tx.get("n") + 1));
        assertEquals(1L, accounts.get("n"), "submitted 3 times, applied once");
        group.loseAnswers(1);
        assertEquals(1L, accounts.put("n", 5L), "the put's answer, not the resubmit's");
    }

    @Test
    void aWriteWithoutAnyAnswerHasAnUnknownOutcome() {
        group.refuseSubmits(3);
        LegioException e = assertThrows(LegioException.class, () -> accounts.put("a", 1L));
        assertTrue(e.getMessage().contains("may or may not"), e.getMessage());
        group.refuseSubmits(2);
        assertNull(accounts.put("a", 1L), "the third submit got through");
        assertEquals(1L, accounts.get("a"));
    }

    @Test
    void attemptsMustBePositive() {
        assertThrows(IllegalArgumentException.class, () -> accounts.transactAndGet(0, tx -> null));
    }
}
