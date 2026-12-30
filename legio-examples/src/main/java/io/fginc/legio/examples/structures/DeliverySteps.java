package io.fginc.legio.examples.structures;

import io.fginc.legio.api.LegioList;
import io.fginc.legio.examples.DemoOutput;
import io.fginc.legio.examples.Demos;
import io.fginc.legio.examples.Expect;
import java.util.ConcurrentModificationException;
import java.util.List;

/** Two members change the steps of one delivery by index. A traversal learns that the steps have moved. */
public final class DeliverySteps {
    private DeliverySteps() {}

    public static void main(String[] args) throws Exception {
        Demos.main("list");
    }

    public static void run(DemoOutput out) throws Exception {
        Pair.run(out, "two members change the steps of the same delivery", (a, b) -> {
            LegioList<String> steps = a.list("steps");
            LegioList<String> sameSteps = b.list("steps");
            for (String step : List.of("load", "drive", "unload")) steps.add(step);
            Pair.show(out, 3, sameSteps.add("drive"));
            sameSteps.add(1, "weigh");
            Pair.show(out, "unload", steps.set(3, "deliver"));
            Pair.show(out, "weigh", steps.remove(1));

            out.step("the list is read two steps at a time");
            var first = steps.page(null, 2);
            Pair.show(out, List.of("load", "drive"), first.elements());
            Pair.show(
                    out,
                    List.of("deliver", "drive"),
                    sameSteps.page(first.next(), 2).elements());

            out.step("a step is inserted between two pages: the traversal starts again");
            sameSteps.add(0, "sign");
            try {
                steps.page(first.next(), 2);
                Expect.that(false, "the steps have moved");
            } catch (ConcurrentModificationException moved) {
                List<String> all = List.of("sign", "load", "drive", "deliver", "drive");
                Pair.show(out, all, steps.page(null, LegioList.MAX_SIZE).elements());
            }
        });
    }
}
