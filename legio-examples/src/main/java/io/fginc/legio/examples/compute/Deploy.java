package io.fginc.legio.examples.compute;

import io.fginc.legio.Applications;
import io.fginc.legio.api.LegioException;
import io.fginc.legio.examples.DemoCluster;
import io.fginc.legio.examples.DemoOutput;
import io.fginc.legio.examples.Demos;
import io.fginc.legio.examples.Expect;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletionException;

/**
 * Applications déployées, de bout en bout. La même classe {@code sample.Counter}, absente du
 * classpath, est déployée sous deux identifiants : les compteurs du second nœud donnent 1, 2, 1
 * (chaque application a ses propres classes). Puis la liste ({@code list}), le retrait
 * ({@code undeploy}, une nouvelle tâche est refusée) et le nettoyage des anciennes versions
 * ({@code retain}) : il ne reste que {@code blue-v3}.
 */
public final class Deploy {
    public static void main(String[] args) throws Exception {
        Demos.main("deploy");
    }

    public static void run(DemoOutput out) throws Exception {
        out.step("Deux applications isolées");
        try (var cluster = DemoCluster.withSlots(2);
                var file = Deploy.class.getResourceAsStream("/bundles/sample/Counter.class")) {
            var a = cluster.start(0);
            var b = cluster.start(1);
            cluster.awaitMembers(2, a, b);
            Expect.that(Deploy.class.getResource("/sample/Counter.class") == null, "Classe absente du classpath");
            // Les fichiers .class par nom binaire : ici une seule classe, lue dans les ressources.
            var classes = Map.of("sample.Counter", file.readAllBytes());
            var apps = a.applications();
            Expect.that(apps.deploy("red", classes), "Premier déploiement");
            Expect.that(!apps.deploy("red", classes), "Version immuable");
            apps.deploy("blue-v1", classes);
            int i = 0;
            for (String app : new String[] {"red", "red", "blue-v1"}) {
                var task = apps.task(app, "sample.Counter");
                Object count =
                        a.executor().submitToMember(b.localMember(), task).join();
                Expect.that(count.equals(i++ == 1 ? 2 : 1), "Deux applications isolées");
                out.println(app + " : " + count);
            }

            // Ce qui est déployé, vu de n'importe quel membre : classes, taille, date.
            out.step("Liste");
            List<Applications.Application> deployed = b.applications().list();
            for (var app : deployed) {
                out.println(app.id() + " : " + app.classes() + " classe, " + app.bytes() + " octets, déployée "
                        + app.deployedAt());
            }
            Expect.that(
                    deployed.stream().map(Applications.Application::id).toList().equals(List.of("blue-v1", "red")),
                    "Deux applications listées");

            // Le retrait libère le chargeur de classes sur chaque membre ; une tâche déjà lancée
            // finirait. Le membre qui retire refuse aussitôt une nouvelle tâche, les autres dès que
            // le retrait leur parvient (événement de map, en quelques millisecondes).
            out.step("Retrait");
            Expect.that(apps.undeploy("red"), "red retirée");
            Expect.that(!apps.undeploy("red"), "Déjà retirée");
            String refused;
            try {
                a.executor()
                        .submitToMember(a.localMember(), apps.task("red", "sample.Counter"))
                        .join();
                refused = null;
            } catch (CompletionException e) {
                refused = e.getCause() instanceof LegioException ? e.getCause().getMessage() : null;
            }
            Expect.that("Application not deployed: red".equals(refused), "Nouvelle tâche refusée");
            out.println("tâche refusée : " + refused);

            // Une version par identifiant, puis on ne garde que la plus récente du préfixe « blue- ».
            out.step("Nettoyage des anciennes versions");
            b.applications().deploy("blue-v2", classes);
            a.applications().deploy("blue-v3", classes);
            List<String> removed = apps.retain("blue-", 1);
            out.println("retirées : " + removed);
            Expect.that(removed.equals(List.of("blue-v2", "blue-v1")), "Anciennes versions retirées");
            Expect.that(
                    apps.list().stream()
                            .map(Applications.Application::id)
                            .toList()
                            .equals(List.of("blue-v3")),
                    "Seule blue-v3 reste");
            Object count = a.executor()
                    .submitToMember(b.localMember(), apps.task("blue-v3", "sample.Counter"))
                    .join();
            Expect.that(count.equals(1), "blue-v3 tourne");
            out.println("blue-v3 : " + count);
        }
    }
}
