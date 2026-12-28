package io.fginc.legio.examples.compute;

import io.fginc.legio.Mandatum;
import io.fginc.legio.examples.DemoCluster;
import io.fginc.legio.examples.DemoOutput;
import io.fginc.legio.examples.Demos;
import io.fginc.legio.examples.Expect;
import io.fginc.legio.python.GraalPython;

/** GraalPy évalue une expression sur l'autre membre. */
public final class Python {
    public static void main(String[] args) throws Exception {
        Demos.main("python");
    }

    public static void run(DemoOutput out) throws Exception {
        out.step("Expression GraalPy");
        try (var cluster = DemoCluster.withSlots(2)) {
            var a = cluster.start(0);
            var b = cluster.start(1);
            cluster.awaitMembers(2, a, b);
            var script = Mandatum.script(new GraalPython(), "sum(range(int(payload)))", new byte[] {'7'});
            String value = a.executor().submitToMember(b.localMember(), script).join();
            Expect.that("21".equals(value), "Expression GraalPy");
            out.println("GraalPy : " + value);
        }
    }
}
