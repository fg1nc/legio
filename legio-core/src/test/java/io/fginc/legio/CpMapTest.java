package io.fginc.legio;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.api.LegioException;
import io.fginc.legio.api.UnknownOutcomeException;
import io.fginc.legio.cp.CpMaps;
import io.fginc.legio.internal.serial.DefaultSerializer;
import io.fginc.legio.internal.time.ThreadScheduler;
import io.fginc.legio.raft.InstantRaftGroup;
import io.fginc.legio.spi.Clock;
import io.fginc.legio.spi.ConsensusGroup;
import java.time.Duration;
import java.util.AbstractSet;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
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
    private final AtomicLong now = new AtomicLong();
    private final Clock clock = new Clock() {
        @Override
        public long millis() {
            return now.get();
        }

        @Override
        public long nanos() {
            return now.get() * 1_000_000;
        }
    };
    /** Runs after the next submit was applied, before its caller learns anything. */
    private Runnable afterSubmit = () -> {};
    /** The member has stopped: its group sends nothing any more. */
    private boolean stopped;
    /** The bytes of the last answer. */
    private int answered;

    private final ConsensusGroup submits = new ConsensusGroup() {
        @Override
        public CompletableFuture<byte[]> submit(byte[] command) {
            if (stopped) {
                return CompletableFuture.failedFuture(new MemberStopped());
            }
            CompletableFuture<byte[]> answer = group.submit(command);
            Runnable after = afterSubmit;
            afterSubmit = () -> {};
            after.run();
            return answer.thenApply(bytes -> {
                answered = bytes.length;
                return bytes;
            });
        }

        @Override
        public CompletableFuture<byte[]> query(byte[] query) {
            if (stopped) {
                return CompletableFuture.failedFuture(new MemberStopped());
            }
            return group.query(query);
        }

        @Override
        public CompletableFuture<byte[]> watch(byte[] query, Duration wait) {
            return group.watch(query, wait);
        }
    };

    private static final class MemberStopped extends LegioException implements ConsensusGroup.Stopped {
        private static final long serialVersionUID = 1L;

        MemberStopped() {
            super("stopped");
        }
    }

    private final CpMaps maps =
            new CpMaps(submits, scheduler, clock, Duration.ofSeconds(5), () -> "tx-" + ids.incrementAndGet());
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
        LegioException e = assertThrows(UnknownOutcomeException.class, () -> accounts.put("a", 1L));
        assertTrue(e.getMessage().contains("may or may not"), e.getMessage());
        group.refuseSubmits(2);
        assertNull(accounts.put("a", 1L), "the third submit got through");
        assertEquals(1L, accounts.get("a"));
    }

    @Test
    void aWriteIsUnknownOnlyIfItWasSentBeforeTheMemberStopped() {
        stopped = true;
        assertThrows(MemberStopped.class, () -> accounts.put("a", 1L), "nothing was sent");
        assertThrows(MemberStopped.class, () -> accounts.get("a"));
        stopped = false;
        assertNull(accounts.get("a"));

        group.loseAnswers(1);
        afterSubmit = () -> stopped = true;
        var unknown = assertThrows(UnknownOutcomeException.class, () -> accounts.put("a", 1L));
        assertTrue(unknown.getMessage().contains("after 1 submit:"), unknown.getMessage());
        stopped = false;
        assertEquals(1L, accounts.get("a"), "applied after all");
    }

    @Test
    void putIfAbsentWritesOnlyAnAbsentKeyInOneCommand() {
        assertNull(accounts.putIfAbsent("a", 1L));
        assertEquals(1L, accounts.putIfAbsent("a", 2L));
        assertEquals(1L, accounts.get("a"), "a present key keeps its value");
        accounts.remove("a");
        assertNull(accounts.putIfAbsent("a", 3L), "a removed key is absent");
        int before = group.submits();
        assertEquals(3L, accounts.putIfAbsent("a", 4L));
        assertEquals(before + 1, group.submits());
        group.beforeNextSubmit(() -> accounts.put("b", 7L));
        assertEquals(7L, accounts.putIfAbsent("b", 8L), "the value present when the command applies");
        group.beforeNextSubmit(() -> accounts.delete("b"));
        assertNull(accounts.putIfAbsent("b", 9L));
        assertEquals(9L, accounts.get("b"));
        assertThrows(NullPointerException.class, () -> accounts.putIfAbsent("x", null));
        assertThrows(NullPointerException.class, () -> accounts.putIfAbsent(null, 1L));
        assertFalse(accounts.containsKey("x"));
    }

    @Test
    void setAndDeleteBringBackNoValue() {
        CpMap<String, byte[]> files =
                new io.fginc.legio.cp.TransactionalMap<>("files", maps, DefaultSerializer.withDefaults());
        byte[] large = new byte[100_000];
        files.set("f", large);
        assertEquals(large.length, files.get("f").length);
        files.set("f", new byte[] {1});
        assertEquals(1, answered, "a status, without the value replaced");
        files.set("f", large);
        files.delete("f");
        assertEquals(1, answered, "a status, without the value removed");
        assertFalse(files.containsKey("f"));
        int before = group.submits();
        files.delete("f");
        assertEquals(before + 1, group.submits(), "an absent key too, in one command and without a read");
        files.put("f", large);
        files.put("f", large);
        assertTrue(answered > large.length, "put answers the value it replaced");
        assertThrows(NullPointerException.class, () -> files.set("x", null));
        assertThrows(NullPointerException.class, () -> files.delete(null));
    }

    /** Increments n in a transaction that {@code write} precedes at the last moment; how many times it ran. */
    private int incrementAfter(Runnable write) {
        AtomicInteger runs = new AtomicInteger();
        group.beforeNextSubmit(write);
        accounts.transact(tx -> {
            runs.incrementAndGet();
            tx.put("n", tx.containsKey("n") ? tx.get("n") + 1 : 1L);
        });
        return runs.get();
    }

    @Test
    void singleKeyWritesConflictWithATransactionThatReadTheKeyTheyChange() {
        assertEquals(2, incrementAfter(() -> accounts.putIfAbsent("n", 20L)), "it had read an absent key");
        assertEquals(21L, accounts.get("n"));
        assertEquals(1, incrementAfter(() -> accounts.putIfAbsent("n", 30L)), "a present key does not change");
        assertEquals(22L, accounts.get("n"));
        assertEquals(2, incrementAfter(() -> accounts.set("n", 10L)));
        assertEquals(11L, accounts.get("n"));
        assertEquals(2, incrementAfter(() -> accounts.delete("n")));
        assertEquals(1L, accounts.get("n"));
    }

    @Test
    void anInsertionWhoseAnswerIsLostDoesNotFindItself() {
        group.loseAnswers(2);
        assertNull(accounts.putIfAbsent("a", 1L), "submitted 3 times, created once");
        assertEquals(1L, accounts.get("a"));
        group.loseAnswers(1);
        afterSubmit = () -> accounts.set("a", 5L);
        assertEquals(1L, accounts.putIfAbsent("a", 2L), "the value found by the first submit");
        group.loseAnswers(1);
        accounts.delete("a");
        assertFalse(accounts.containsKey("a"));
    }

    @Test
    void aWriteIsNotSentAgainOnceTheGroupMayHaveForgottenItsAnswer() {
        Runnable late = () -> {
            now.addAndGet(6 * 60_000);
            group.advance(6 * 60_000);
        };
        group.loseAnswers(1);
        afterSubmit = late;
        int before = group.submits();
        assertThrows(UnknownOutcomeException.class, () -> accounts.putIfAbsent("a", 1L));
        assertEquals(before + 1, group.submits());
        assertEquals(1L, accounts.get("a"));
        group.loseAnswers(1);
        afterSubmit = late;
        assertThrows(
                UnknownOutcomeException.class,
                () -> accounts.transact(tx -> tx.put("a", tx.get("a") + 1)),
                "sent again, it would conflict with itself and run twice");
        assertEquals(2L, accounts.get("a"));
        assertNull(accounts.putIfAbsent("b", 1L), "a new write is not concerned");
    }

    @Test
    void concurrentInsertionsHaveOneWinnerPerKey() throws Exception {
        int callers = 8;
        int keys = 200;
        List<CompletableFuture<List<Long>>> found = new ArrayList<>();
        for (long c = 0; c < callers; c++) {
            long me = c;
            CompletableFuture<List<Long>> done = new CompletableFuture<>();
            found.add(done);
            Thread.ofVirtual().start(() -> {
                List<Long> present = new ArrayList<>();
                for (int k = 0; k < keys; k++) {
                    present.add(accounts.putIfAbsent("k" + k, me));
                }
                done.complete(present);
            });
        }
        int[] winners = new int[keys];
        for (int c = 0; c < callers; c++) {
            List<Long> present = found.get(c).get(30, TimeUnit.SECONDS);
            for (int k = 0; k < keys; k++) {
                long value = accounts.get("k" + k);
                if (present.get(k) == null) {
                    winners[k]++;
                    assertEquals(c, value);
                } else {
                    assertEquals(value, present.get(k), "a loser gets the value of the winner");
                }
            }
        }
        for (int won : winners) {
            assertEquals(1, won);
        }
    }

    @Test
    void attemptsMustBePositive() {
        assertThrows(IllegalArgumentException.class, () -> accounts.transactAndGet(0, tx -> null));
    }
}
