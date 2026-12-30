package io.fginc.legio.examples.structures;

import io.fginc.legio.api.LegioMultiMap;
import io.fginc.legio.examples.DemoOutput;
import io.fginc.legio.examples.Demos;
import java.util.List;

/** Two members add orders to the same customer. Both see them in order, each one once. */
public final class CustomerOrders {
    private CustomerOrders() {}

    public static void main(String[] args) throws Exception {
        Demos.main("multimap");
    }

    public static void run(DemoOutput out) throws Exception {
        Pair.run(out, "two members add orders to the same customer", (a, b) -> {
            LegioMultiMap<String, String> orders = a.multiMap("orders");
            LegioMultiMap<String, String> sameOrders = b.multiMap("orders");
            Pair.show(out, true, orders.add("ada", "order-1"));
            Pair.show(out, true, sameOrders.add("ada", "order-2"));
            Pair.show(out, false, sameOrders.add("ada", "order-1"));
            Pair.show(out, List.of("order-1", "order-2"), orders.values("ada"));
            Pair.show(out, true, orders.remove("ada", "order-1"));
            Pair.show(out, List.of("order-2"), sameOrders.removeAll("ada"));
            Pair.show(out, 0, orders.count("ada"));
        });
    }
}
