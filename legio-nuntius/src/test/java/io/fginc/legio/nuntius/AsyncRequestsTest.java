package io.fginc.legio.nuntius;

import static org.junit.jupiter.api.Assertions.*;

import io.fginc.legio.api.LegioMap;
import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

@Timeout(15)
class AsyncRequestsTest {
    private final AsyncRequests requests = new AsyncRequests();
    /** The answers of the requests sent, in the order they left. */
    private final List<CompletableFuture<String>> network = new CopyOnWriteArrayList<>();

    private CompletableFuture<String> send() {
        return requests.submit(() -> {
            var answer = new CompletableFuture<String>();
            network.add(answer);
            return answer;
        });
    }

    private static <T> T done(CompletableFuture<T> result) throws Exception {
        return result.get(5, TimeUnit.SECONDS);
    }

    @Test
    void onlySomeAreOnTheNetworkAndTheOthersFollowInOrder() throws Exception {
        var results = new ArrayList<CompletableFuture<String>>();
        for (int i = 0; i < LegioMap.MAX_ASYNC; i++) results.add(send());
        assertEquals(AsyncRequests.ON_NETWORK, network.size());
        assertInstanceOf(
                RejectedExecutionException.class,
                assertThrows(ExecutionException.class, () -> done(send())).getCause());
        assertEquals(AsyncRequests.ON_NETWORK, network.size(), "nothing sent for a refused operation");
        for (int i = 0; i < LegioMap.MAX_ASYNC; i++) {
            network.get(i).complete("answer " + i);
            assertEquals("answer " + i, done(results.get(i)));
            assertEquals(Math.min(LegioMap.MAX_ASYNC, AsyncRequests.ON_NETWORK + i + 1), network.size());
        }
    }

    @Test
    void aCancelledOperationThatWaitsIsNeverSentAndLeavesItsPlace() throws Exception {
        for (int i = 0; i < LegioMap.MAX_ASYNC - 1; i++) send();
        var waiting = send();
        assertTrue(send().isCompletedExceptionally());
        assertTrue(waiting.cancel(true));
        var next = send();
        assertFalse(next.isDone());
        for (int i = 0; i < LegioMap.MAX_ASYNC; i++) network.get(i).complete("x");
        assertEquals("x", done(next));
        assertEquals(LegioMap.MAX_ASYNC, network.size());
    }

    @Test
    void aCancelledOperationThatWasSentKeepsItsPlace() {
        var sent = send();
        for (int i = 1; i < LegioMap.MAX_ASYNC; i++) send();
        assertTrue(sent.cancel(true));
        assertFalse(network.get(0).isDone(), "the request goes on");
        assertTrue(send().isCompletedExceptionally());
        network.get(0).complete("x");
        assertFalse(send().isDone());
    }

    /** Thousands of requests that end at once, on a closed client for example, do not nest. */
    @Test
    void requestsThatEndAtOnceFollowOneAnother() throws Exception {
        var first = new CompletableFuture<Void>();
        for (int i = 0; i < AsyncRequests.ON_NETWORK; i++) requests.submit(() -> first);
        var refused = new ArrayList<CompletableFuture<?>>();
        var depths = new CopyOnWriteArrayList<Integer>();
        for (int i = AsyncRequests.ON_NETWORK; i < LegioMap.MAX_ASYNC; i++)
            refused.add(requests.submit(() -> {
                depths.add(new Throwable().getStackTrace().length);
                throw new IllegalStateException("closed");
            }));
        first.complete(null);
        for (var result : refused)
            assertInstanceOf(
                    IllegalStateException.class,
                    assertThrows(ExecutionException.class, () -> done(result)).getCause());
        assertEquals(refused.size(), depths.size());
        assertEquals(1, depths.stream().distinct().count());
    }

    @Test
    void theApplicationSeesTheExceptionItselfOnAThreadOfItsOwn() throws Exception {
        var failure = new IOException("lost");
        var seen = new CompletableFuture<Throwable>();
        var thread = new CompletableFuture<Thread>();
        send().whenComplete((value, error) -> {
            thread.complete(Thread.currentThread());
            seen.complete(error);
        });
        network.get(0).thenApply(answer -> answer); // a dependent future wraps the exception
        network.get(0).completeExceptionally(failure);
        assertSame(failure, done(seen));
        assertNotSame(Thread.currentThread(), done(thread));
    }
}
