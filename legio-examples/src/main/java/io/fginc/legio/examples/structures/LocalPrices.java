package io.fginc.legio.examples.structures;

import io.fginc.legio.examples.Await;
import io.fginc.legio.examples.DemoOutput;
import io.fginc.legio.examples.Demos;
import java.util.Map;

/** Replication is asynchronous. Once the price arrives, every read on B is local. */
public final class LocalPrices {
    private LocalPrices() {}

    public static void main(String[] args) throws Exception {
        Demos.main("replicated-map");
    }

    public static void run(DemoOutput out) throws Exception {
        Pair.run(out, "B reads the price from its own copy", (a, b) -> {
            a.memberReplicatedMap("prices").put("apple", 3);
            Map<String, Integer> prices = b.memberReplicatedMap("prices");
            Await.until("replication", () -> prices.containsKey("apple"));
            Pair.show(out, 3, prices.get("apple"));
        });
    }
}
