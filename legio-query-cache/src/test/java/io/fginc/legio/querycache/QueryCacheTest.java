package io.fginc.legio.querycache;

import static org.junit.jupiter.api.Assertions.*;

import io.fginc.legio.api.LegioException;
import io.fginc.legio.api.MapFollower;
import io.fginc.legio.api.Registration;
import io.fginc.legio.querycache.QueryCache.State;
import java.time.Duration;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/** What a view makes of the calls of its registration. */
@Timeout(30)
class QueryCacheTest {

    /** Two partitions: 0 and 1. The test makes the calls. */
    private static final class Source implements QueryCache.Source<String, Integer> {
        MapFollower<String, Integer> follower;
        volatile int closed;

        @Override
        public Registration follow(MapFollower<String, Integer> follower) {
            this.follower = follower;
            return () -> closed++;
        }

        void load(int partition, int remaining, String... keys) {
            for (String key : keys) follower.onEntry(partition, key, 1);
            follower.onLoaded(partition, remaining);
        }
    }

    private static Thread started(Runnable body) {
        Thread thread = new Thread(body);
        thread.setDaemon(true);
        thread.start();
        return thread;
    }

    private final Source source = new Source();

    private QueryCache<String, Integer> open(int maxEntries) {
        return QueryCache.open("orders", maxEntries, source);
    }

    @Test
    void readsWaitForEveryPartition() throws Exception {
        try (var view = open(10)) {
            source.load(0, 1, "a");
            assertEquals(State.LOADING, view.state());
            assertFalse(view.awaitReady(Duration.ofMillis(20)));
            assertThrows(IllegalStateException.class, () -> view.get("a"));
            assertThrows(IllegalStateException.class, () -> view.containsKey("a"));
            assertThrows(IllegalStateException.class, view::size);
            assertThrows(IllegalStateException.class, view::entries);
            Thread waiter = started(() -> source.load(1, 0, "b"));
            assertTrue(view.awaitReady(Duration.ofDays(100_000)));
            waiter.join();
            assertEquals(State.READY, view.state());
            assertEquals(Map.of("a", 1, "b", 1), view.entries());
            assertEquals(1, view.get("a"));
            assertNull(view.get("c"));
            assertFalse(view.containsKey("c"));
            assertEquals("orders", view.name());
        }
    }

    @Test
    void aStaleViewAnswersThenForgetsWhatIsNotGivenAgain() throws Exception {
        try (var view = open(10)) {
            source.load(0, 1, "a", "b");
            source.load(1, 0, "c");
            source.follower.onStale(0);
            assertEquals(State.STALE, view.state());
            Thread.sleep(2);
            assertTrue(view.status().staleFor().toNanos() > 0);
            assertEquals(3, view.size(), "the last known entries");
            source.follower.onEntry(0, "a", 2);
            source.follower.onStale(0); // again, during the load: "a" is in doubt too
            source.follower.onEntry(0, "d", 1);
            source.follower.onRemoved(0, "b");
            source.follower.onStale(1);
            source.follower.onLoaded(0, 1);
            assertEquals(State.STALE, view.state());
            assertEquals(Map.of("c", 1, "d", 1), view.entries());
            source.follower.onLoaded(1, 0);
            assertEquals(Map.of("d", 1), view.entries());
            assertEquals(State.READY, view.state());
            assertEquals(Duration.ZERO, view.status().staleFor());

            source.follower.onStale(-1);
            assertEquals(State.STALE, view.state());
            source.follower.onLoaded(1, 1);
            assertEquals(1, view.size());
            source.follower.onLoaded(0, 0);
            assertEquals(0, view.size());
        }
    }

    @Test
    void changesComeWithoutALoad() {
        try (var view = open(10)) {
            source.load(0, 0, "a");
            var before = view.entries();
            source.follower.onEntry(0, "b", 5);
            source.follower.onRemoved(0, "a");
            source.follower.onRemoved(0, "never given");
            source.follower.onUnreadable(0);
            assertEquals(Map.of("b", 5), view.entries());
            assertEquals(Map.of("a", 1), before, "a copy");
            assertThrows(UnsupportedOperationException.class, before::clear);
            assertEquals(1, view.status().unreadable());
            assertEquals(State.READY, view.state());
        }
    }

    @Test
    void oneEntryTooManyEndsTheViewAndFreesIt() {
        var view = open(2);
        source.load(0, 0, "a", "b");
        source.follower.onEntry(0, "a", 2); // no entry more
        assertEquals(State.READY, view.state());
        source.follower.onEntry(0, "c", 1);
        assertEquals(State.CLOSED, view.state());
        assertEquals(1, source.closed);
        var status = view.status();
        assertEquals(0, status.entries());
        assertEquals(2, status.maxEntries());
        assertTrue(status.cause().getMessage().contains("orders needs more than its 2"), status.toString());
        var refused = assertThrows(IllegalStateException.class, () -> view.get("a"));
        assertSame(status.cause(), refused.getCause());
        assertThrows(IllegalStateException.class, () -> view.awaitReady(Duration.ofSeconds(10)));
        view.close();
        assertEquals(1, source.closed);
        assertSame(status.cause(), view.status().cause());
    }

    /** During a load, entries that no longer match still take room: they are not what the caller asked for. */
    @Test
    void entriesInDoubtMakeRoomForTheOnesGiven() {
        try (var view = open(2)) {
            source.load(0, 1, "a");
            source.load(1, 0, "b");
            source.follower.onStale(0);
            source.follower.onStale(1);
            source.follower.onEntry(1, "c", 1);
            source.follower.onEntry(1, "d", 1);
            assertEquals(State.STALE, view.state());
            assertEquals(Map.of("c", 1, "d", 1), view.entries());
            source.follower.onEntry(0, "e", 1);
            assertEquals(State.CLOSED, view.state());
        }
    }

    @Test
    void closingStopsTheUpdates() throws Exception {
        var view = open(10);
        source.load(0, 1, "a");
        var waiting = new CountDownLatch(1);
        var failure = new java.util.concurrent.atomic.AtomicReference<Throwable>();
        Thread waiter = started(() -> {
            waiting.countDown();
            try {
                view.awaitReady(Duration.ofSeconds(20));
            } catch (Throwable e) {
                failure.set(e);
            }
        });
        assertTrue(waiting.await(5, TimeUnit.SECONDS));
        view.close();
        view.close();
        waiter.join();
        assertInstanceOf(IllegalStateException.class, failure.get());
        assertEquals(1, source.closed);
        // a call already on its way
        source.follower.onEntry(0, "b", 1);
        source.follower.onLoaded(1, 0);
        source.follower.onStale(-1);
        assertEquals(State.CLOSED, view.state());
        assertEquals(0, view.status().entries());
        assertNull(view.status().cause());
    }

    @Test
    void theEndOfTheSourceEndsTheView() {
        var view = open(10);
        source.load(0, 0, "a");
        var cause = new LegioException("refused");
        source.follower.onEnd(cause);
        assertEquals(State.CLOSED, view.state());
        assertSame(cause, view.status().cause());
        assertThrows(IllegalStateException.class, view::entries);
    }

    /** The calls start before the registration is returned: a view may end first. */
    @Test
    void aViewThatEndsWhileItOpensStillClosesItsRegistration() {
        var closed = new java.util.concurrent.atomic.AtomicInteger();
        var view = QueryCache.<String, Integer>open("small", 1, follower -> {
            follower.onEntry(0, "a", 1);
            follower.onEntry(0, "b", 1);
            return closed::incrementAndGet;
        });
        assertEquals(State.CLOSED, view.state());
        assertEquals(1, closed.get());
    }

    @Test
    @SuppressWarnings("resource") // the point of the test
    void aViewDroppedWithoutBeingClosedIsClosed() throws Exception {
        open(10);
        source.load(0, 0, "a");
        long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
        while (source.closed == 0 && System.nanoTime() < end) {
            System.gc();
            Thread.sleep(20);
        }
        assertEquals(1, source.closed);
    }

    @Test
    void invalidArgumentsAreRefusedBeforeAnythingIsOpened() {
        assertThrows(IllegalArgumentException.class, () -> QueryCache.open(" ", 1, source));
        assertThrows(IllegalArgumentException.class, () -> QueryCache.open(null, 1, source));
        assertThrows(IllegalArgumentException.class, () -> QueryCache.open("v", 0, source));
        assertThrows(NullPointerException.class, () -> QueryCache.<String, Integer>open("v", 1, null));
        assertNull(source.follower);
    }
}
