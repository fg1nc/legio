[Guide de Legio](../README.fr.md) / Workflows · [English](workflows.md)

<!-- À garder synchronisé avec workflows.md. -->

# Enchaîner un calcul, un total et un export

Un workflow relie plusieurs calculs. Le cluster les mène jusqu’au bout, même si tous ses membres s’arrêtent. Chaque étape finie garde son résultat sur disque et n’est jamais refaite.

L’exemple suit un transporteur imaginaire. Il simule les colis en retard de ses 600 tournées, les totalise par dépôt, puis écrit le rapport dans une table.

| Étape | Lit | Rend |
| --- | --- | --- |
| `late`, un batch | Les tournées figées | Les colis en retard de chaque tournée |
| `by-depot`, un Dataset | Les tournées et `late` | Un total par dépôt |
| `report`, un export | `by-depot` | Les lignes de la table |

Pour lire, filtrer et totaliser des fichiers sans écrire de Java, voir [Décrire un workflow dans un fichier](workflow-files.fr.md).

## 1. Lancer la démo

À la racine du dépôt :

```bash
./gradlew demo -Pdemo=workflow
```

En une minute environ, trois membres démarrent, s’arrêtent en pleine simulation, puis terminent à leur retour. Vérifiez trois points dans la sortie :

- le nombre de tournées simulées deux fois est plus petit que celui affiché à l’arrêt ;
- le rapport a une ligne par dépôt ;
- après l’effacement et la seconde exécution, la table a toujours le même nombre de lignes.

Le code est dans [`ParcelWorkflow`](../../legio-examples/src/main/java/io/fginc/legio/examples/workflow/ParcelWorkflow.java) et [`ParcelDatabase`](../../legio-examples/src/main/java/io/fginc/legio/examples/workflow/ParcelDatabase.java).

## 2. Écrire les étapes

Une étape est un record nommé. Ses composants `Output` disent ce qu’elle lit. Il n’y a pas d’autre déclaration de dépendance.

| Étape | Interface | Résultat |
| --- | --- | --- |
| Un calcul par indice | `BatchTask<T>` | Une valeur par indice |
| Un traitement d’ensemble | `DatasetTask<K, V>` | Une entrée par clé |
| Des lignes à écrire hors du cluster | `ExportTask` | Aucun, rien ne la lit |

```java
record ByDepot(Output<Long, Route> routes, Output<Long, Integer> late) implements DatasetTask<String, Total> {
    public KeyedDataset<String, Total> plan(DatasetInputs in) {
        return in.dataset(routes)
                .join(in.dataset(late))
                .values()
                .toKeyed(
                        pair -> pair.left().depot(),
                        pair -> new Total(1, pair.left().parcels(), pair.right()))
                .reduceByKey(Total::plus);
    }
}
```

**Rendez toujours le même résultat pour les mêmes entrées.** Une étape interrompue est rejouée. Pour un tirage aléatoire, dérivez la graine de l’indice avec `new SimulationSeed(graine).forIndex(indice)`.

## 3. Relier les étapes

Le JAR des étapes et les données d’entrée sont d’abord figés sur disque. Vous pouvez ensuite modifier la map d’origine ou redéployer l’application : le workflow n’en voit rien.

```java
var batches = DurableBatches.on(node, "parcel-objects");
var code = batches.freezeCode(Path.of("parcels.jar"));

var builder = Workflow.named("late-parcels-2026-12-24", code);
var routes = builder.input("routes", batches.freeze("routes/2026-12-24", "routes"), Long.class, Route.class);
var late = builder.batch("late", 0, 600, new Simulate(42, routes), credits);
var totals = builder.dataset("by-depot", new ByDepot(routes, late));
builder.export("report", new Report(totals), "parcels", "late_parcels");
Workflow workflow = builder.build();
```

`parcels` est le nom d’une `ExportDestination`, une classe de votre application présente sur chaque membre. L’adresse et le mot de passe de la base restent dans cette classe, jamais dans le workflow. Voir [Exporter un résultat](../../legio-workflow/README.fr.md#exporter-un-résultat).

## 4. Soumettre et suivre

```java
var workflows = Workflows.on(node, "parcel-objects");
workflows.submit(workflow);
workflows.status("late-parcels-2026-12-24").steps()
        .forEach(step -> log.info("{} {} {}", step.name(), step.state(), step.error()));
```

Envoyer deux fois la même demande ne lance rien de plus. Un autre code, une autre entrée ou une autre étape sous le même identifiant est refusé.

| Ce qui arrive | Ce que fait le cluster | Ce que vous faites |
| --- | --- | --- |
| Un membre s’arrête | Un autre continue le workflow | Rien |
| Tous les membres s’arrêtent | Au retour, il reprend les étapes non finies | Relancez les membres avec leurs répertoires |
| La base ne répond plus | L’export réessaie sans limite de temps, `error` dit pourquoi | Réparez la base, ou annulez |
| Une étape échoue | Les étapes qui ne la lisent pas finissent, puis le workflow passe à `FAILED` | Corrigez, puis soumettez sous un autre identifiant |
| Vous annulez, même pendant un export | Les calculs s’arrêtent. L’export en cours est écrit en entier ou pas du tout | Regardez la table avant de recommencer |

Pour la configuration des membres, voir [Exécuter un workflow](../../legio-workflow/README.fr.md#exécuter-un-workflow).

### Voir l’exécution

Ouvrez [la page web](../reference/observability.fr.md#console-web), puis **Workflows** dans le menu de gauche. Cliquez sur un workflow.

![Le graphe, la chronologie et les attentes d’un workflow de neuf étapes](../images/workflow.png)

- **Le graphe** montre les étapes et leurs liens. Cliquez sur une étape pour lire ses tentatives, ses attentes et ce
  qu’elle a consommé.
- **La chronologie** montre qui conduisait le workflow, les attentes et les échecs. Un arrêt complet y apparaît aussi.
- **Ce qui a pris du temps** cite les étapes et les attentes qui ont fixé la durée.
- **Rejouer à l’écran** déroule les faits enregistrés, à la vitesse choisie. Rien n’est recalculé ni exporté à nouveau.

Pour savoir pourquoi un workflow a duré plus longtemps que la veille, cochez les deux dans la liste, puis **Comparer**.

Un workflow [décrit dans un fichier](workflow-files.fr.md#revoir-le-fichier-dans-la-page-web) a aussi un onglet **Fichier**.

En Java, `workflows.history(id)` rend les mêmes faits. Voir
[Comprendre une exécution](../../legio-workflow/README.fr.md#comprendre-une-exécution).

## 5. Effacer un workflow terminé

Tout reste sur disque jusqu’à votre demande. Copiez les résultats à garder, puis :

```java
workflows.forget("late-parcels-2026-12-24");
batches.clean(Duration.ofDays(7));
```

`forget` refuse un workflow en cours. Si un arrêt le coupe, refaites l’appel. `clean` retire ensuite le code et les entrées que plus rien n’utilise.

Vous pouvez reprendre le même identifiant. Toutes les étapes sont alors recalculées. La base, elle, se souvient :

- le même export n’ajoute aucune ligne ;
- un export dont le code, les entrées ou les paramètres ont changé ajoute ses lignes à celles d’avant.

Pour écrire deux fois le même export, prenez un autre identifiant.

## 6. Repartir d’une sauvegarde

La sauvegarde des maps garde les étapes finies et l’avancement des lots. Elle ne garde pas l’état du workflow : après la restauration, `status` rend `null`. Il faut soumettre à nouveau.

1. Arrêtez l’ancien cluster.
2. Démarrez des membres vides avec la même configuration.
3. Restaurez depuis un seul membre avec `node.restoreMaps(...)`.
4. Soumettez les mêmes workflows, avec les mêmes identifiants.

Les étapes présentes dans la sauvegarde sont reprises, les autres sont calculées. Un export fait après la sauvegarde n’est pas écrit deux fois.

Cette garantie s’arrête dans deux cas. Si vos tâches ne rendent pas toujours le même résultat, les maps recalculées peuvent différer des lignes déjà exportées. Si la base est restaurée à une date antérieure à l’export et que son étape était finie, rien ne le refait : effacez le workflow, puis soumettez-le.

Entraînez-vous sur des machines d’essai. Voir [Repartir d’une sauvegarde](../../legio-workflow/README.fr.md#repartir-dune-sauvegarde) et [Persistance et restauration](persistence.fr.md).
