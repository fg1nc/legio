package io.fginc.legio.examples.structures;

import io.fginc.legio.examples.Await;
import io.fginc.legio.examples.DemoOutput;
import io.fginc.legio.examples.Demos;

/** Both members count locally. After replication each sees the net total of 7. */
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
        });
    }
}
