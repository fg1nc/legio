package io.fginc.legio.examples.compute;

import io.fginc.legio.ClusterJobs;
import io.fginc.legio.examples.Await;
import io.fginc.legio.examples.DemoCluster;
import io.fginc.legio.examples.DemoOutput;
import io.fginc.legio.examples.Demos;
import io.fginc.legio.examples.Expect;

/** Un identifiant suffit pour retrouver un calcul après la disparition du client initial. */
public final class Durable {
    public static void main(String[] args) throws Exception {
        Demos.main("durable");
    }

    public static void run(DemoOutput out) throws Exception {
        out.step("File répliquée et résultat après départ");
        try (var cluster = DemoCluster.withSlots(2)) {
            var a = cluster.start(0);
            var b = cluster.start(1);
            cluster.awaitMembers(2, a, b);
            a.jobs().submit("total", ctx -> 6 * 7);
            a.shutdown();
            var jobs = b.jobs();
            Await.until(
                    "File répliquée et résultat après départ",
                    () -> jobs.status("total").state() == ClusterJobs.State.SUCCEEDED);
            Expect.that(jobs.result("total").equals(42), "File répliquée et résultat après départ");
            out.println("Résultat sur le survivant : " + jobs.result("total"));
            jobs.remove("total");
        }
    }
}
