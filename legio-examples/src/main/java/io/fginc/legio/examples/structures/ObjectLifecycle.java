package io.fginc.legio.examples.structures;

import static io.fginc.legio.api.DistributedObjects.MAP;
import static io.fginc.legio.api.DistributedObjects.QUEUE;

import io.fginc.legio.api.DistributedObjects.Ref;
import io.fginc.legio.examples.DemoOutput;
import io.fginc.legio.examples.Demos;
import java.util.List;

/** The objects of a cluster are listed, measured, then one of them is destroyed and its name used again. */
public final class ObjectLifecycle {
    private ObjectLifecycle() {}

    public static void main(String[] args) throws Exception {
        Demos.main("objects");
    }

    public static void run(DemoOutput out) throws Exception {
        Pair.run(out, "two members share a map and a queue", (a, b) -> {
            a.map("orders").put("o-1", "42.00");
            var lines = b.queue("orders", 10);
            for (String line : List.of("pen", "paper", "ink")) lines.offer(line);
            Pair.show(
                    out,
                    List.of(new Ref(MAP, "orders"), new Ref(QUEUE, "orders")),
                    a.objects().list().objects());

            out.step("each member did a part of the work, the cluster measures are the same everywhere");
            Pair.show(out, 3L, a.objects().statistics(QUEUE, "orders").cluster().get("elements"));
            Pair.show(
                    out,
                    b.objects().statistics(MAP, "orders").cluster(),
                    a.objects().statistics(MAP, "orders").cluster());

            out.step("destroying the queue leaves the map of the same name, and works once");
            Pair.show(out, true, a.objects().destroy(QUEUE, "orders"));
            Pair.show(out, false, a.objects().destroy(QUEUE, "orders"));
            Pair.show(out, "42.00", b.map("orders").get("o-1"));

            out.step("the handle opened before goes on, with a new queue");
            Pair.show(out, null, lines.poll());
            lines.offer("stapler");
            Pair.show(out, "stapler", a.queue("orders", 10).peek());
        });
    }
}
