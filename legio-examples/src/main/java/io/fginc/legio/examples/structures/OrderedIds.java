package io.fginc.legio.examples.structures;

import io.fginc.legio.examples.DemoOutput;
import io.fginc.legio.examples.Demos;
import java.util.List;
import java.util.TreeSet;

/** Sort as strings. Each member sequences its own IDs, even within a millisecond. */
public final class OrderedIds {
    private OrderedIds() {}

    public static void main(String[] args) throws Exception {
        Demos.main("ids");
    }

    public static void run(DemoOutput out) throws Exception {
        Pair.run(out, "unique ids that sort by creation time", (a, b) -> {
            String first = a.nextId();
            String second = a.nextId();
            var ids = new TreeSet<>(List.of(first, second, b.nextId()));
            Pair.show(out, true, first.compareTo(second) < 0 && ids.size() == 3);
            ids.forEach(out::println);
        });
    }
}
