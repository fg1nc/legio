package io.fginc.legio.examples.structures;

import io.fginc.legio.api.StaleReplicaException;
import io.fginc.legio.examples.Await;
import io.fginc.legio.examples.DemoOutput;
import io.fginc.legio.examples.Demos;

/**
 * Both members count locally. After replication each sees the net total of 7. A user who changes member then
 * reads a copy that includes their own change, never an older one.
 */
public final class SalesCounter {
    private SalesCounter() {}

    public static void main(String[] args) throws Exception {
        Demos.main("counter");
    }

    public static void run(DemoOutput out) throws Exception {
        Pair.run(out, "each member counts locally, both see the net total", (a, b) -> {
            var left = a.counter("sales");
            var right = b.counter("sales");
            left.addAndGet(9);
            right.addAndGet(-2);
            Await.until("replication", () -> left.get() == 7 && right.get() == 7);
            Pair.show(out, 7L, left.get());

            // The next request of the same user reaches the other member.
            var written = left.add(5, "");
            Await.until("the copy that this user has seen", () -> {
                try {
                    return right.read(written.observation()).total() == 12;
                } catch (StaleReplicaException late) {
                    return false;
                }
            });
            Pair.show(out, 12L, right.get());
        });
    }
}
