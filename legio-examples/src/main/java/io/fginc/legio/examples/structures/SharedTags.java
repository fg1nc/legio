package io.fginc.legio.examples.structures;

import io.fginc.legio.examples.Await;
import io.fginc.legio.examples.DemoOutput;
import io.fginc.legio.examples.Demos;
import java.util.Set;

/** Independent additions converge to the same two tags on both members. */
public final class SharedTags {
    private SharedTags() {}

    public static void main(String[] args) throws Exception {
        Demos.main("set");
    }

    public static void run(DemoOutput out) throws Exception {
        Pair.run(out, "additions made apart converge on both members", (a, b) -> {
            Set<String> left = a.memberSet("tags");
            Set<String> right = b.memberSet("tags");
            left.add("red");
            right.add("blue");
            Await.until("replication", () -> left.size() == 2 && right.size() == 2);
            Pair.show(out, Set.of("red", "blue"), right);
        });
    }
}
