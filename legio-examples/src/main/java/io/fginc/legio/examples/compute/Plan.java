package io.fginc.legio.examples.compute;

import io.fginc.legio.examples.Await;
import io.fginc.legio.examples.DemoCluster;
import io.fginc.legio.examples.DemoOutput;
import io.fginc.legio.examples.Demos;
import io.fginc.legio.examples.Expect;

/** Chaque étape reçoit le résultat validé de la précédente, même après un changement de primaire. */
public final class Plan {
    public static void main(String[] args) throws Exception {
        Demos.main("plan");
    }

    public static void run(DemoOutput out) throws Exception {
        out.step("Reprise par étape");
        try (var cluster = DemoCluster.withSlots(2)) {
            var a = cluster.start(0);
            var b = cluster.start(1);
            cluster.awaitMembers(2, a, b);
            var jobs = a.jobs();
            jobs.submitPlan("invoice", ctx -> 40, (ctx, subtotal) -> (int) subtotal + 2);
            var observer = b.jobs();
            Await.until("Reprise par étape", () -> observer.status("invoice").completedSteps() == 2);
            Expect.that(observer.result("invoice").equals(42), "Reprise par étape");
            out.println("Deux étapes validées : " + observer.result("invoice"));
        }
    }
}
