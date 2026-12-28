package io.fginc.legio.examples.compute;

import io.fginc.legio.examples.Await;
import io.fginc.legio.examples.DemoCluster;
import io.fginc.legio.examples.DemoOutput;
import io.fginc.legio.examples.Demos;
import io.fginc.legio.examples.Expect;

/** Deux inscriptions du même nom. Chaque échéance UTC ne doit apparaître qu'une fois. */
public final class Periodic {
    public static void main(String[] args) throws Exception {
        Demos.main("cron");
    }

    public static void run(DemoOutput out) throws Exception {
        out.step("Une exécution par échéance");
        try (var cluster = DemoCluster.withSlots(2)) {
            var a = cluster.start(0);
            var b = cluster.start(1);
            cluster.awaitMembers(2, a, b);
            var ticks = b.<Long, Integer>memberMap("ticks");
            a.jobs().schedule("pulse", "* * * * * *", ctx -> {
                long tick = ctx.legio().jobs().status("pulse").dueMillis();
                return ctx.<Long, Integer>map("ticks").merge(tick, 1, Integer::sum);
            });
            Expect.that(!b.jobs().schedule("pulse", "* * * * * *", ctx -> null), "Une exécution par échéance");
            Await.until("Une exécution par échéance", () -> ticks.size() >= 2);
            out.println("Inscriptions vues du deuxième membre " + b.jobs().registrations());
            b.jobs().remove("pulse");
            Expect.that(ticks.values().stream().allMatch(n -> n == 1), "Une exécution par échéance");
            out.println("Exécutions par échéance : " + ticks);
        }
    }
}
