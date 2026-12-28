package io.fginc.legio;

import static org.junit.jupiter.api.Assertions.*;

import java.io.Serializable;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;

/** A long entry processor holds its partition: the member's timer thread must stay free meanwhile. */
class TimerThreadTest {

    static final CountDownLatch STARTED = new CountDownLatch(1);
    static final CountDownLatch RELEASE = new CountDownLatch(1);

    static final class Hold implements EntryProcessor<String, String, String>, Serializable {
        @Override
        public String process(EntryProcessor.Entry<String, String> entry) {
            STARTED.countDown();
            try {
                RELEASE.await(30, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            return "done";
        }
    }

    @Test
    void aPartitionHeldForSecondsNeverBlocksTheTimerThread() throws Exception {
        int port = TestPorts.free(1)[0];
        try (LegioNode legio = LegioNode.start(LegioConfig.builder()
                .clusterName("timer-thread-" + System.nanoTime())
                .bindAddress("127.0.0.1")
                .publicAddress("127.0.0.1")
                .port(port)
                .portAutoIncrement(false)
                .multicast(false)
                .persistIdentity(false)
                .banner(false)
                .build())) {
            LegioMap<String, String> map = legio.memberMap("held");
            map.set("k", "v");
            CompletableFuture<String> processed =
                    CompletableFuture.supplyAsync(() -> map.executeOnKey("k", new Hold()));
            assertTrue(STARTED.await(30, TimeUnit.SECONDS));
            List<String> stuck = new ArrayList<>();
            try {
                // The periodic tasks (expiry, indexes, hand-off) run every second and need the partition.
                long end = System.nanoTime() + Duration.ofMillis(3500).toNanos();
                while (System.nanoTime() < end) {
                    Thread.sleep(250);
                    for (Map.Entry<Thread, StackTraceElement[]> e :
                            Thread.getAllStackTraces().entrySet()) {
                        Thread thread = e.getKey();
                        if (thread.getName().startsWith("legio-timer") && waitsInLegio(thread, e.getValue())) {
                            stuck.add(thread.getName() + " " + thread.getState());
                        }
                    }
                }
            } finally {
                RELEASE.countDown();
            }
            assertEquals("done", processed.get(30, TimeUnit.SECONDS));
            assertEquals(List.of(), stuck);
        }
    }

    /** Whether the timer thread is blocked or waiting inside Legio's code rather than in its executor. */
    private static boolean waitsInLegio(Thread thread, StackTraceElement[] stack) {
        Thread.State state = thread.getState();
        if (state != Thread.State.BLOCKED && state != Thread.State.WAITING && state != Thread.State.TIMED_WAITING) {
            return false;
        }
        for (StackTraceElement frame : stack) {
            if (frame.getClassName().startsWith("io.fginc.legio.")
                    && !frame.getClassName().startsWith("io.fginc.legio.internal.time.ThreadScheduler")) {
                return true;
            }
        }
        return false;
    }
}
