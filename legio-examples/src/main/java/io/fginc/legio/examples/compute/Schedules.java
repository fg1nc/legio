package io.fginc.legio.examples.compute;

import io.fginc.legio.ClusterJobs;
import io.fginc.legio.ClusterJobs.ScheduledRun;
import io.fginc.legio.LegioNode;
import io.fginc.legio.Mandatum;
import io.fginc.legio.api.Schedule;
import io.fginc.legio.examples.Await;
import io.fginc.legio.examples.DemoCluster;
import io.fginc.legio.examples.DemoOutput;
import io.fginc.legio.examples.Demos;
import io.fginc.legio.examples.Expect;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/** La même tâche, dont la première exécution dure 3 s, sur un calendrier, à fréquence fixe et avec un délai fixe. */
public final class Schedules {
    private static final Duration SECOND = Duration.ofSeconds(1);

    private Schedules() {}

    public static void main(String[] args) throws Exception {
        Demos.main("schedules");
    }

    public static void run(DemoOutput out) throws Exception {
        try (var cluster = DemoCluster.withSlots(2)) {
            var a = cluster.start(0);
            var b = cluster.start(1);
            cluster.awaitMembers(2, a, b);

            out.step("Une exécution longue décale chaque mode à sa façon");
            var modes = Map.of(
                    "calendrier", Schedule.cron("* * * * * *"),
                    "frequence", Schedule.fixedRate(SECOND),
                    "delai", Schedule.fixedDelay(SECOND));
            modes.forEach((id, when) -> a.jobs().schedule(id, when, report(id)));
            for (String id : List.of("calendrier", "frequence", "delai")) {
                Await.until("cinq exécutions de " + id, () -> ended(b, id).size() >= 5);
                List<ScheduledRun> runs = ended(b, id);
                out.println(id + ", prévu puis lancé, en secondes : " + times(runs));
                ScheduledRun first = runs.get(0), second = runs.get(1);
                long expected = id.equals("delai") ? first.endedMillis() + 1_000 : first.dueMillis() + 1_000;
                Expect.that(second.dueMillis() == expected, "Deuxième échéance de " + id);
                b.jobs().cancel(id);
            }

            out.step("Une tâche différée garde son état et son résultat");
            a.jobs().schedule("rappel", Schedule.after(SECOND), ctx -> "Rappel envoyé");
            Expect.that(b.jobs().status("rappel").state() == ClusterJobs.State.WAITING, "Le rappel attend");
            Await.until("le rappel", () -> b.jobs().status("rappel").state() == ClusterJobs.State.SUCCEEDED);
            out.println(b.jobs().result("rappel"));
        }
    }

    private static Mandatum<Long> report(String id) {
        return ctx -> {
            long run = ctx.legio().jobs().status(id).attempts();
            if (run == 1) Thread.sleep(3_000);
            return run;
        };
    }

    private static List<ScheduledRun> ended(LegioNode node, String id) {
        return node.jobs().runs(id).stream()
                .filter(run -> run.endedMillis() > 0)
                .toList();
    }

    /** Les instants comptent à partir de la première échéance. */
    private static List<String> times(List<ScheduledRun> runs) {
        long origin = runs.get(0).dueMillis();
        var times = new ArrayList<String>();
        for (ScheduledRun run : runs)
            times.add("%.1f puis %.1f"
                    .formatted((run.dueMillis() - origin) / 1000.0, (run.startedMillis() - origin) / 1000.0));
        return times;
    }
}
