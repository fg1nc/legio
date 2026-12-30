# legio-workflow

Ce module enchaîne des calculs par lots en un workflow que le cluster mène jusqu’au bout, même si des membres
s’arrêtent. Les branches indépendantes avancent en même temps, et une étape terminée n’est jamais refaite.

**En cours.** Seules les étapes Batch s’exécutent. Une étape Dataset se définit et se contrôle, mais un workflow qui
en contient une est refusé à la soumission. L’export vers un fichier ou une base et l’effacement d’un workflow
terminé ne sont pas encore là.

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
var stressed = workflow.batch("stressed", 0, 100_000, new Scenario(43, positions), credits);
workflow.batch("report", 0, 100, new Report(losses, stressed), credits);
Workflow close = workflow.build();
```

`losses` et `stressed` ne dépendent pas l’une de l’autre. `report` lit les deux. La sortie d’une étape Batch a l’indice
pour clé et le résultat pour valeur. Une étape Dataset se déclare de même par
`workflow.dataset("exposure", new Exposure(positions))`.

**Indices en échec.** Un seul indice en échec fait échouer l’étape Batch. Pour en tolérer, donnez leur nombre en
dernier argument : `workflow.batch("losses", 0, 100_000, task, credits, 50)`. Un indice toléré n’a pas de ligne dans
ce que lisent les étapes suivantes. Dès que le nombre est dépassé, l’étape échoue sans attendre la fin du lot.

## Exécuter un workflow

Activez `Workflows.COORDINATION` sur tous les membres qui calculent, et donnez-leur ce module. Le reste suit les règles
d’un [lot durable](../legio-batch/README.md#figer-le-code-et-les-entrées) : trois votants CP fixes sur trois machines déclarées, et des
écritures sur disque avant chaque réponse. Une seule famille de maps est à rendre persistante, celle des objets figés.

```java
LegioConfig.builder()
        .service(Workflows.COORDINATION)
        .cpVoters("A", "B", "C")
        .persistentMaps("risk-objects*")
        .persistenceSync(LegioConfig.PersistenceSync.ALWAYS)
        // nodeId, dataDir, topology…
```

```java
var workflows = Workflows.on(node, "risk-objects");
WorkflowReceipt receipt = workflows.submit(close);

// Plus tard, depuis n’importe quel membre
WorkflowStatus status = workflows.status("close-2026-12-24");
status.steps().forEach(step ->
        System.out.println(step.name() + " " + step.state() + " " + step.attempts() + " " + step.error()));
if (status.state() == WorkflowStatus.State.SUCCEEDED) {
    var losses = node.<Long, Batch.Result<Double>>memberMap(status.step("losses").output());
}
```

| Appel | Règle |
| --- | --- |
| `submit` | La même demande rend le même reçu, depuis tout membre et même une fois le workflow fini. Un autre code, une autre entrée ou une autre étape sous le même identifiant est refusé par une `JobRefusedException` de motif `CONFLICT` : prenez un nouvel identifiant |
| `status` | L’état du workflow et, pour chaque étape, son état, l’identifiant de son lot, le nombre de tentatives, l’erreur et la map de sortie. `null` si le workflow est inconnu |
| `cancel` | L’annulation est enregistrée avant tout, puis les lots en cours s’arrêtent. Elle tient après un arrêt complet. Rend `false` si le workflow est inconnu ou déjà terminé |

Une `UnknownOutcomeException` dit que la réponse s’est perdue : refaites le même appel.

Tout membre qui a le service peut suivre et annuler tous les workflows. Ne modifiez jamais une map de sortie.

### États

| Étape | Sens |
| --- | --- |
| `PENDING` | Attend les étapes qu’elle lit, ou une place : 32 étapes au plus avancent en même temps dans un workflow |
| `RUNNING` | Son lot est soumis. `error` dit ce qu’elle attend, par exemple une machine absente |
| `SUCCEEDED` | Sa sortie est complète et ne changera plus |
| `FAILED` | Trop d’indices en échec, ou lot en échec. `error` nomme un indice et son exception |
| `BLOCKED` | Une étape qu’elle lit, directement ou non, a échoué. `error` la nomme |
| `CANCELLED` | Le workflow a été annulé avant sa fin |

Une étape en échec ne bloque que ce qui la lit : les autres branches vont au bout, puis le workflow passe à `FAILED`.
Un workflow en échec ou annulé ne repart pas. Pour le refaire, soumettez-le sous un autre identifiant.

### Pannes

- **Perte du membre qui conduit.** Un seul membre conduit un workflow. S’il quitte le cluster, un autre prend le relais
  en quelques secondes. S’il reste mais ne donne plus signe, le relais a lieu après dix secondes. L’ancien ne
  peut alors plus rien décider.
- **Arrêt de tous les membres.** Au retour, les étapes finies gardent leur sortie. Les autres reprennent après leur
  dernier segment enregistré, 256 indices au plus étant recalculés par lot. Vos tâches doivent donc tolérer le rejeu.
- **Votant absent.** Un workflow accepté continue avec les deux autres. Une nouvelle soumission attend son retour.
- **Mise à jour.** Un workflow commence et finit avec la même version de Legio et la même version majeure de Java.
  Finissez-le ou annulez-le avant.

Publier la sortie d’une étape demande une place de calcul sur chaque membre. Des tâches très longues sur toutes les
places retardent donc les étapes suivantes.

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

À la soumission s’ajoutent les refus d’un lot durable (membre qui ne garderait pas les données, votant absent, classe
absente des JAR, entrée jamais figée), une étape Dataset et un membre de calcul sans `Workflows.COORDINATION`.

Si votre application est un module Java, ouvrez le paquet de vos tâches à `io.fginc.legio.workflow`, sauf si le record est public
dans un paquet exporté.

## Clés des étapes

`close.steps()` donne les entrées et les étapes, chacune après celles qu’elle lit, avec sa clé. La clé est le SHA-256 de
tout ce dont le résultat dépend : le code figé, les paramètres, la plage, la tolérance et les crédits, le contenu des
entrées et les clés des étapes lues. La même définition donne les mêmes clés dans toutes les JVM.

- Changer une entrée ou un paramètre change la clé de l’étape concernée et de celles qui en dépendent, pas des autres.
- Changer un JAR change la clé de toutes les étapes.
- L’identifiant du workflow et l’ordre de déclaration ne comptent pas. Renommer une étape change la clé de celles qui la lisent.
