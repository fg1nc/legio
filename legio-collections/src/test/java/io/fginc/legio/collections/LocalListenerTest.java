package io.fginc.legio.collections;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.EntryEvent.Type;
import io.fginc.legio.spi.ServiceScheduler;
import java.lang.reflect.Proxy;
import java.nio.ByteBuffer;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/** The queue of one listener, on real threads. */
@Timeout(60)
class LocalListenerTest {
    /** Only starts tasks, each on its own thread. */
    private static final ServiceScheduler THREADS = (ServiceScheduler) Proxy.newProxyInstance(
            ServiceScheduler.class.getClassLoader(), new Class<?>[] {ServiceScheduler.class}, (self, method, args) -> {
                if (!method.getName().equals("execute")) throw new UnsupportedOperationException(method.getName());
                Thread.startVirtualThread((Runnable) args[1]);
                return null;
            });

    private static ByteBuffer number(int n) {
        return ByteBuffer.wrap(ByteBuffer.allocate(4).putInt(n).array());
    }

    /** Positive for a change, negative for a loss. */
    private static final class Recorder implements LocalListener.Sink {
        final List<Integer> calls = new CopyOnWriteArrayList<>();
        final AtomicInteger inside = new AtomicInteger();
        final CountDownLatch entered = new CountDownLatch(1);
        final CountDownLatch gate = new CountDownLatch(1);

        @Override
        public void changed(LocalListener.Change change) {
            assertEquals(1, inside.incrementAndGet(), "one call at a time");
            entered.countDown();
            try {
                gate.await();
            } catch (InterruptedException stopped) {
                throw new IllegalStateException(stopped);
            }
            calls.add(ByteBuffer.wrap(change.key()).getInt());
            inside.decrementAndGet();
            if (calls.size() == 1) throw new IllegalStateException("the next call still comes");
        }

        @Override
        public void lost(long count) {
            calls.add((int) -count);
        }

        void await(int size) throws InterruptedException {
            while (calls.size() < size) Thread.sleep(1);
        }
    }

    @Test
    void concurrentWritersAreHeardInTheOrderOfTheirLockAndNothingIsLostWithoutAWord() throws Exception {
        var recorder = new Recorder();
        recorder.gate.countDown();
        var listener = new LocalListener("s", THREADS, null, false, recorder);
        var lock = new Object();
        int[] next = {0};
        int writers = 8, each = 5_000;
        var threads = new Thread[writers];
        for (int w = 0; w < writers; w++)
            threads[w] = Thread.ofPlatform().start(() -> {
                for (int i = 0; i < each; i++) {
                    synchronized (lock) {
                        listener.offer(number(++next[0]), Type.ADDED, null, null);
                    }
                }
            });
        for (Thread t : threads) t.join();
        int expected = 0;
        for (int i = 0; expected < writers * each; i++) {
            recorder.await(i + 1);
            int call = recorder.calls.get(i);
            if (call > 0) assertEquals(++expected, call);
            else expected -= call;
        }
        assertEquals(writers * each, expected);
    }

    @Test
    void aFullQueueDropsWhatFollowsAndSaysSoAtItsPlace() throws Exception {
        var recorder = new Recorder();
        var listener = new LocalListener("s", THREADS, null, false, recorder);
        listener.offer(number(1), Type.ADDED, null, null);
        recorder.entered.await();
        for (int i = 2; i <= LocalListener.MAX_CHANGES + 8; i++) listener.offer(number(i), Type.ADDED, null, null);
        recorder.gate.countDown();
        recorder.await(LocalListener.MAX_CHANGES + 2);
        listener.offer(number(0), Type.ADDED, null, null);
        recorder.await(LocalListener.MAX_CHANGES + 3);
        int last = LocalListener.MAX_CHANGES + 1;
        assertEquals(List.of(last, -7, 0), recorder.calls.subList(last - 1, last + 2));
    }

    @Test
    void largeValuesFillTheQueueSooner() throws Exception {
        var recorder = new Recorder();
        var listener = new LocalListener("s", THREADS, null, true, recorder);
        byte[] large = new byte[(int) (LocalListener.MAX_BYTES / 4)];
        for (int i = 1; i <= 10; i++) {
            listener.offer(number(i), Type.UPDATED, large, large);
            recorder.entered.await();
        }
        recorder.gate.countDown();
        recorder.await(4);
        assertEquals(List.of(1, 2, 3, -7), recorder.calls);
    }

    @Test
    void aClosedListenerDropsWhatWaitsAndOnlyItsKeyIsQueued() throws Exception {
        var recorder = new Recorder();
        var listener = new LocalListener("s", THREADS, number(7), true, recorder);
        listener.offer(number(6), Type.ADDED, null, new byte[1]);
        listener.offer(number(7), Type.ADDED, null, new byte[1]);
        assertTrue(recorder.entered.await(10, TimeUnit.SECONDS));
        listener.offer(number(7), Type.REMOVED, new byte[1], null);
        listener.close();
        recorder.gate.countDown();
        recorder.await(1);
        listener.offer(number(7), Type.ADDED, null, new byte[1]);
        Thread.sleep(50);
        assertEquals(List.of(7), recorder.calls);
        assertFalse(recorder.calls.contains(6));
    }
}
