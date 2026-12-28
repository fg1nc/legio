package io.fginc.legio.examples.compute;

import io.fginc.legio.examples.Await;
import io.fginc.legio.examples.DemoCluster;
import io.fginc.legio.examples.DemoOutput;
import io.fginc.legio.examples.Demos;
import io.fginc.legio.examples.Expect;

/** Le service suit le primaire de sa clé. Arrêtons ce membre pour voir la relève. */
public final class Singleton {
    public static void main(String[] args) throws Exception {
        Demos.main("service");
    }

    public static void run(DemoOutput out) throws Exception {
        out.step("Bascule du singleton");
        try (var cluster = DemoCluster.withSlots(2)) {
            var a = cluster.start(0);
            var b = cluster.start(1);
            cluster.awaitMembers(2, a, b);
            a.jobs().service("leader", ctx -> {
                ctx.map("hosts").put("leader", ctx.member().uuid());
                Thread.sleep(Long.MAX_VALUE);
                return null;
            });
            Await.until("Bascule du singleton", () -> b.memberMap("hosts").containsKey("leader"));
            String first = b.<String, String>memberMap("hosts").get("leader");
            var owner = first.equals(a.localMember().uuid()) ? a : b;
            var other = owner == a ? b : a;
            Expect.that(owner.memberMap("hosts").localKeySet().contains("leader"), "Bascule du singleton");
            owner.shutdown();
            Await.until(
                    "Bascule du singleton",
                    () -> other.localMember()
                            .uuid()
                            .equals(other.memberMap("hosts").get("leader")));
            out.println("Service : " + first + " → " + other.localMember().uuid());
            other.jobs().remove("leader");
        }
    }
}
