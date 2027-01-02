[Guide de Legio](../README.fr.md) / Compute · [English](getting-started-compute.md)

<!-- À garder synchronisé avec getting-started-compute.md. -->

# Premiers pas avec Compute · Estimer π par Monte-Carlo

Estimez π avec un million de points répartis entre deux membres. Chaque point donne une réponse vraie ou fausse. Le membre qui lance le calcul compte les réponses vraies au fil des pages.

## 1. Lancer la démo

Avec un JDK 25, ouvrez un terminal à la racine du [dépôt Legio](https://github.com/fg1nc/legio). Sous Windows, remplacez `./gradlew` par `gradlew.bat`. La démo lance deux membres locaux dans la même JVM et les ferme à la fin. Elle fonctionne sans Docker.

```bash
./gradlew demo -Pdemo=batch-monte-carlo
```

Avec la graine `2026`, la démo compte **784 953 points** dans le quart de disque et affiche **π ≈ 3,139812**. Elle compare ce compteur au résultat séquentiel sur les mêmes points.

## 2. Comprendre le calcul

Tirez `x` et `y` indépendamment et uniformément entre 0 inclus et 1 exclu. Le point est dans le quart de disque de rayon 1 si `x² + y² ≤ 1`. Le carré a une aire de 1 et le quart de disque une aire de π/4. Multipliez donc la proportion de points retenus par quatre.

`4 × 784 953 / 1 000 000 = 3,139812`

## 3. Exécuter le lot en Java

Préparez les bibliothèques et un dossier de travail dans un terminal macOS ou Linux.

```bash
./gradlew :legio-examples:installDist
cp_legio="$PWD/legio-examples/build/install/legio-demo/lib/*"
cd "$(mktemp -d)"
```

Enregistrez ce code dans `Pi.java` dans ce dossier. Le programme utilise `DemoCluster`, un utilitaire des exemples de Legio qui choisit deux ports libres sur `127.0.0.1`.

```java
import io.fginc.legio.batch.Batch;
import io.fginc.legio.batch.SimulationSeed;
import io.fginc.legio.examples.DemoCluster;
import java.util.SplittableRandom;

public class Pi {
    record Trial(SimulationSeed seed) implements Batch.Function<Boolean> {
        public Boolean apply(long index) {
            var random = new SplittableRandom(seed.forIndex(index));
            double x = random.nextDouble();
            double y = random.nextDouble();
            return x * x + y * y <= 1;
        }
    }

    public static void main(String[] args) throws Exception {
        int n = 1_000_000;
        var trial = new Trial(new SimulationSeed(2026));
        try (var cluster = DemoCluster.withSlots(2)) {
            var a = cluster.start(0, c -> c.javaSerializationAllow(Trial.class.getName()));
            var b = cluster.start(1, c -> c.javaSerializationAllow(Trial.class.getName()));
            cluster.awaitMembers(2, a, b);

            var batch = new Batch<>(0, n, trial);
            var credits = new Batch.Credits(4, 3L * 1024 * 1024, 512 * 1024);
            long hits = 0;
            try (var cursor = batch.cursor(a, credits, 1000)) {
                for (var page = cursor.nextPage(); !page.isEmpty(); page = cursor.nextPage()) {
                    for (var result : page) {
                        if (result instanceof Batch.Value<Boolean> v && v.value()) hits++;
                    }
                }
                if (cursor.errors() != 0 || cursor.delivered() != n) {
                    throw new IllegalStateException("Incomplete batch");
                }
            }
            System.out.println(hits + " / " + n);
            System.out.println("π ≈ " + 4.0 * hits / n);
        }
    }
}
```

Compilez et lancez le programme dans le même terminal.

```bash
javac -cp "$cp_legio" Pi.java
java -Dlogback.configurationFile=legio-examples-logback.xml -cp ".:$cp_legio" Pi
```

Résultat attendu

```text
784953 / 1000000
π ≈ 3.139812
```

## 4. Vérifier le résultat

- `Batch` distribue les indices de 0 à 999 999. Chaque membre autorise explicitement la classe `Trial` pour recevoir le travail.
- `seed.forIndex(index)` associe les mêmes tirages à un indice, même si un autre membre reprend le travail.
- `Credits` limite les paquets et les octets en vol. Le curseur lit jusqu’à 1 000 résultats par page. Seul le compteur `hits` s’accumule. Le programme vérifie que tous les résultats sont arrivés sans erreur avant de diviser.

**À essayer.** Remplacez `1000` par `250` dans `batch.cursor` et relancez après compilation. Le compteur reste le même. Changez ensuite la graine pour obtenir un autre échantillon. Augmenter le nombre de points réduit en général l’erreur, sans garantir une amélioration à chaque essai.

[Code de la démo](../../legio-examples/src/main/java/io/fginc/legio/examples/compute/BatchMonteCarlo.java) · [API Batch](../../legio-batch/README.fr.md) · [Calculer sur les données d’une map](compute.fr.md)
