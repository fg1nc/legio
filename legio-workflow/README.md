# legio-workflow

**En cours.** Ce module définit et contrôle un workflow d’étapes Batch et Dataset. Il ne l’exécute pas encore :
rien ne permet de le soumettre, et l’export vers un fichier ou une base n’est pas là non plus.

Ajoutez `io.fginc.legio:legio-workflow` à la même version que Legio. Le module apporte
[`legio-batch`](../legio-batch/README.md) et [`legio-dataset-client`](../legio-dataset-client/README.md).

## Définir un workflow

Une étape est un record nommé. Ses composants sont ses paramètres. Ceux de type `Output<K, V>` sont les entrées et les
étapes qu’elle lit : c’est la seule déclaration des dépendances.

```java
record Scenario(long seed, Output<String, Position> positions) implements BatchTask<Double> {
    @Override
    public Double apply(long index, BatchInputs in) {
        return Pricing.loss(in.map(positions), new SimulationSeed(seed).forIndex(index));
    }
}

record Exposure(Output<String, Position> positions) implements DatasetTask<String, Double> {
    @Override
    public KeyedDataset<String, Double> plan(DatasetInputs in) {
        return in.dataset(positions).values()
                .toKeyed(Position::desk, Position::amount)
                .reduceByKey(Double::sum);
    }
}
```

Le code et les entrées sont figés par `DurableBatches`, comme pour un
[lot durable](../legio-batch/README.md#figer-le-code-et-les-entrées).

```java
var code = batches.freezeCode(Path.of("risk-v7.jar"));
var frozen = batches.freeze("positions/2026-12-24", "positions");

var workflow = Workflow.named("close-2026-12-24", code);
var positions = workflow.input("positions", frozen, String.class, Position.class);
var losses = workflow.batch("losses", 0, 100_000, new Scenario(42, positions), credits);
var exposure = workflow.dataset("exposure", new Exposure(positions));
var report = workflow.dataset("report", new Report(losses, exposure));
Workflow close = workflow.build();
```

`losses` et `exposure` ne dépendent pas l’une de l’autre. `report` lit les deux. La sortie d’une étape Batch a l’indice
pour clé et le résultat pour valeur.

**Indices en échec.** Un seul indice en échec doit faire échouer l’étape Batch. Pour en tolérer, donnez leur nombre en
dernier argument : `workflow.batch("losses", 0, 100_000, task, credits, 50)`. Un indice toléré n’aura pas de ligne dans
la sortie.

## Ce qui est refusé

Chaque méthode du constructeur refuse aussitôt une étape invalide par une `IllegalArgumentException`, qui nomme l’étape
et dit quoi changer. Les mêmes contrôles sont refaits sur la définition relue depuis ses octets.

| Refus | Correction |
| --- | --- |
| Lambda ou classe ordinaire comme tâche | Un record nommé qui implémente `BatchTask` ou `DatasetTask` |
| Type brut ou variable de type, dans le résultat ou dans un `Output` | Les types réels |
| Type attendu différent de celui que donne l’étape lue, même caché par une conversion | Le type exact, sans `?` : `Output<String, Position>` |
| `Output` d’un autre constructeur | Celui que ce constructeur a rendu |
| `Output` rangé dans une liste ou un autre objet | Un composant du record par `Output` |
| Cycle, étape inconnue (définition relue) | Le message donne le chemin du cycle |
| Nom déjà pris, ou autre chose que 1 à 64 lettres, chiffres, `_` ou `-` (100 pour le workflow) | Un autre nom |
| Paramètre non sérialisable | `Serializable`, ou un champ `transient` |
| `HashSet`, `HashMap`, `Set.of` ou `Map.of` de plus d’un élément, dont l’ordre varie d’une JVM à l’autre | `List`, `TreeSet`, `TreeMap` ou leurs variantes `Linked` |
| Plus de 1 Mio de paramètres par étape, 1 000 entrées et étapes, ou 16 Mio en tout | Mettre les données dans une map figée et la lire comme entrée |

Si votre application est un module Java, ouvrez le paquet de vos tâches à `io.fginc.legio.workflow`, sauf si le record est public
dans un paquet exporté.

## Clés des étapes

`close.steps()` donne les entrées et les étapes, chacune après celles qu’elle lit, avec sa clé. La clé est le SHA-256 de
tout ce dont le résultat dépend : le code figé, les paramètres, la plage, la tolérance et les crédits, le contenu des
entrées et les clés des étapes lues. La même définition donne les mêmes clés dans toutes les JVM.

- Changer une entrée ou un paramètre change la clé de l’étape concernée et de celles qui en dépendent, pas des autres.
- Changer un JAR change la clé de toutes les étapes.
- L’identifiant du workflow et l’ordre de déclaration ne comptent pas. Renommer une étape change la clé de celles qui la lisent.
