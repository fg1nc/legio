<!-- À garder synchronisé avec README.md. -->

# legio-workflow

[English](README.md)

Ce module enchaîne des étapes Batch et Dataset en un workflow que le cluster mène jusqu’au bout, même si des membres
s’arrêtent. Les branches indépendantes avancent en même temps, et une étape terminée n’est jamais refaite. Des étapes
d’export écrivent les résultats dans une base ou dans des fichiers, une seule fois.

Pour le suivre pas à pas, voir le [guide des workflows](../docs/guides/workflows.fr.md).

Ajoutez `io.fginc.legio:legio-workflow` à la même version que Legio. Le module apporte
[`legio-batch`](../legio-batch/README.fr.md) et [`legio-dataset-client`](../legio-dataset-client/README.fr.md).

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
[lot durable](../legio-batch/README.fr.md#figer-le-code-et-les-entrées).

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
pour clé et le résultat pour valeur.

Une étape Dataset se déclare de même par `workflow.dataset("exposure", new Exposure(positions))`. Sa sortie est
l’ensemble des entrées du dataset rendu par `plan`, chaque clé une seule fois. Zéro entrée est une sortie valable.
Une étape lit de la même façon la sortie d’une étape Batch, celle d’une étape Dataset et une entrée figée.

**Indices en échec.** Un seul indice en échec fait échouer l’étape Batch. Pour en tolérer, donnez leur nombre en
dernier argument : `workflow.batch("losses", 0, 100_000, task, credits, 50)`. Un indice toléré n’a pas de ligne dans
ce que lisent les étapes suivantes. Dès que le nombre est dépassé, l’étape échoue sans attendre la fin du lot.

## Lire des données hors du cluster

Une étape Dataset ou d’export peut lire des fichiers ou une table, sans passer par une map. Créez la source dans `plan`
ou `rows`, avec une adresse et un mot de passe connus des membres :

```java
record Sales(String day) implements DatasetTask<String, Double> {
    @Override
    public KeyedDataset<String, Double> plan(DatasetInputs in) {
        return in.read(SalesFiles.of(day)) // une DataSource de votre application
                .toKeyed(row -> (String) row.get("city"), row -> (Double) row.get("amount"))
                .reduceByKey(Double::sum);
    }
}
```

- Une étape reprise relit les données. Une fois l’étape finie, les suivantes lisent sa sortie : les données peuvent
  changer ou disparaître.
- La clé de l’étape ne couvre pas le contenu lu. Mettez une date ou une version dans les paramètres quand il change.
- Toutes les classes de la source doivent être dans le code figé.

Pour lire, filtrer, totaliser et écrire sans code Java, décrivez le workflow dans un
[fichier YAML](../legio-workflow-yaml/README.fr.md).

## Exporter un résultat

Une étape d’export écrit des lignes hors du cluster. Le workflow ne connaît que le nom de la destination. L’adresse et
le mot de passe restent sur les membres.

```java
record ReportRows(Output<String, Double> report) implements ExportTask {
    @Override
    public Dataset<Row> rows(DatasetInputs in) {
        return in.dataset(report).entries()
                .map(line -> Row.of(List.of("desk", "amount"), line.getKey(), line.getValue()));
    }
}

var report = workflow.dataset("report", new Report(losses, exposure));
workflow.export("publish", new ReportRows(report), "reporting", "daily_risk");
```

La destination est une classe de votre application, présente sur tous les membres qui calculent :

```java
public final class Reporting implements ExportDestination {
    @Override
    public String name() {
        return "reporting";
    }

    @Override
    public DataSink<Row> open(String table) {
        return JdbcSink.into(JdbcConnector.url(System.getenv("REPORTING_URL"), "legio", "REPORTING_PASSWORD"), table);
    }

    @Override
    public String describe(Throwable failure) {
        return failure instanceof SQLException sql ? "SQLState " + sql.getSQLState() : null;
    }
}
```

Nommez-la dans `META-INF/services/io.fginc.legio.spi.Connector`, ou dans une clause `provides` si votre application est un
module Java. Elle n’a pas à être dans le code figé. `open` reçoit le dernier argument de `export` : refusez-y les
cibles inattendues par une `IllegalArgumentException`. Cette cible est gardée sur disque et visible dans la
définition : n’y mettez jamais de mot de passe.

`open` peut rendre un [`JdbcSink`](../legio-dataset-jdbc/README.fr.md), un [`CsvSink`](../legio-dataset-csv/README.fr.md),
un [`ParquetSink`](../legio-dataset-parquet/README.fr.md) ou votre propre `DataSink`, qui doit alors être
[répétable](../legio-dataset-client/README.fr.md). Pour des fichiers, donnez un dossier que tous les membres partagent, et un
dossier nouveau pour chaque export. Donnez aussi une durée limite à vos connexions : une base qui ne répond pas
occupe une place de calcul.

### Ce qui est garanti

Les lignes d’un export viennent d’un seul calcul et sont écrites par un seul membre : une transaction, ou un fichier
montré par un renommage. Un export recommencé garde son identifiant, donné par `child` dans `status`, et la destination
reconnaît ce qu’elle a déjà.

| Moment | Ce que voit un lecteur de la destination |
| --- | --- |
| Avant la fin de l’export | Rien, puis toutes les lignes d’un coup. Jamais une partie |
| Arrêt d’un membre ou de tous, à n’importe quel moment | Le même résultat après la reprise : toutes les lignes, une fois |
| Étape `SUCCEEDED` | Toutes les lignes, une fois |
| Étape `FAILED` ou `CANCELLED`, ou workflow annulé | Rien ou toutes les lignes : la réponse de la destination a pu se perdre. Cherchez `child` dans `legio_commits` ou dans `_SUCCESS` |

La garantie s’arrête là :

- **Un autre identifiant de workflow est un autre export.** Celui d’un workflow [effacé puis soumis à
  nouveau](#effacer-un-workflow) reste le même. Avant de refaire sous un autre nom un workflow en échec ou
  annulé, vérifiez que la destination n’a pas déjà les lignes. À l’inverse, le même workflow soumis à un autre cluster
  sous le même identifiant n’écrit rien de plus.
- **La mémoire est dans la destination.** N’effacez pas les lignes de `legio_commits`, ni `_SUCCESS`, tant que le workflow
  peut reprendre. Une base restaurée à une date antérieure perd l’export, et l’étape reste `SUCCEEDED`.
- **Plusieurs exports ne forment pas une transaction.** L’un peut être visible avant l’autre.
- **La base doit être transactionnelle**, table des marques comprise.
- **L’ordre des lignes n’est pas gardé.**
- **Un export qui remplace un répertoire** (`overwriting()`) laisse l’ancien résultat jusqu’à ce que le nouveau soit
  écrit. Un calcul qui échoue ne change donc rien. Au moment du remplacement, le répertoire est vide un court instant.

Rien ne lit la sortie d’un export. Pour faire suivre un export d’un calcul, faites deux workflows. Pour un très gros
volume, déclarez plusieurs exports, chacun avec une partie des lignes.

### Quand la destination ne répond pas

L’étape reste `RUNNING` et recommence, avec des pauses qui montent à une minute, sans limite de temps. `error` dit
pourquoi. Une base arrêtée dix minutes ne fait donc pas perdre le calcul. Réparez-la, ou annulez le workflow.

L’étape échoue aussitôt si la destination refuse par une `IllegalStateException` ou une `IllegalArgumentException` : dossier déjà
occupé, cible inattendue. Elle échoue aussi si le calcul d’une ligne lance une exception ; cette tentative n’écrit alors rien.

`error` ne montre que les classes des exceptions de la destination, car leurs messages contiennent parfois une adresse ou
un mot de passe. Pour en dire plus, rendez un texte sans secret dans `describe`. Pour garder le détail, écrivez-le dans
le journal de votre application à cet endroit.

## Exécuter un workflow

Activez `Workflows.COORDINATION` sur tous les membres qui calculent, et donnez-leur ce module. Pour des étapes Dataset
ou d’export, activez aussi `Datasets.SERVICE` et ajoutez [`legio-dataset`](../legio-dataset/README.fr.md). Le reste suit les règles
d’un [lot durable](../legio-batch/README.fr.md#figer-le-code-et-les-entrées) : trois votants CP fixes sur trois machines déclarées, et des
écritures sur disque avant chaque réponse. Une seule famille de maps est à rendre persistante, celle des objets figés.

```java
LegioConfig.builder()
        .service(Workflows.COORDINATION)
        .service(Datasets.SERVICE)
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
    var exposure = node.<String, Double>memberMap(status.step("exposure").output());
}
```

| Appel | Règle |
| --- | --- |
| `submit` | La même demande rend le même reçu, depuis tout membre et même une fois le workflow fini. Un autre code, une autre entrée ou une autre étape sous le même identifiant est refusé par une `JobRefusedException` de motif `CONFLICT` : prenez un nouvel identifiant, ou effacez l’ancien workflow |
| `status` | L’état du workflow et, pour chaque étape, son état, l’identifiant de son lot ou de son export (`null` pour une étape Dataset), le nombre de tentatives, l’erreur et la map de sortie. `null` si le workflow est inconnu |
| `history` | Ce qui s’est passé et quand : voir [Comprendre une exécution](#comprendre-une-exécution). `null` si le workflow est inconnu |
| `cancel` | L’annulation est enregistrée avant tout, puis les calculs en cours s’arrêtent, en quelques secondes. Elle tient après un arrêt complet. Un export en cours s’annule aussi, mais il peut encore aboutir quelques secondes : l’étape est alors `CANCELLED` et les lignes sont dans la destination. Rend `false` si le workflow est inconnu ou déjà terminé |
| `forget` | Efface un workflow réussi, en échec ou annulé, avec tout ce que ses étapes ont écrit dans le cluster. Lance une `IllegalStateException` tant qu’il n’est pas terminé. Rend `false` s’il n’y a rien à effacer. Voir [ci-dessous](#effacer-un-workflow) |

Une `UnknownOutcomeException` dit que la réponse s’est perdue : refaites le même appel.

Tout membre qui a le service peut suivre, annuler et effacer tous les workflows. Ne modifiez jamais une map de sortie.

### États

| Étape | Sens |
| --- | --- |
| `PENDING` | Attend les étapes qu’elle lit, ou une place : 32 étapes au plus avancent en même temps dans un workflow |
| `RUNNING` | Son calcul est lancé. `error` dit ce qu’elle attend, par exemple une machine absente ou une base arrêtée |
| `SUCCEEDED` | Sa sortie est complète et ne changera plus. Export : les lignes sont dans la destination |
| `FAILED` | Batch : trop d’indices en échec, ou lot en échec. `error` nomme un indice et son exception. Dataset : votre code a lancé une exception, ou le cluster a fait échouer trois tentatives. Export : de même, ou la destination a refusé |
| `BLOCKED` | Une étape qu’elle lit, directement ou non, a échoué. `error` la nomme |
| `CANCELLED` | Le workflow a été annulé avant sa fin |

Une étape en échec ne bloque que ce qui la lit : les autres branches vont au bout, puis le workflow passe à `FAILED`.
Un workflow en échec ou annulé ne repart pas. Pour le refaire, soumettez-le sous un autre identifiant, ou
effacez-le d’abord.

### Comprendre une exécution

`workflows.history("close-2026-12-24")` rend les faits datés de l’exécution, pendant et après elle. Ils
suffisent pour dessiner la chronologie, expliquer les attentes et comparer deux workflows. Ils sont écrits avec l’état
du workflow : ils survivent à un arrêt complet et disparaissent avec lui.

| Fait | Contenu |
| --- | --- |
| Étape | Ce qu’elle lit, sa clé, son début, sa fin, ses tentatives et ce qu’elle a consommé |
| `TAKEOVER` | Le nouveau conducteur, pourquoi l’ancien ne conduit plus, et l’intervalle où personne ne conduisait. Un arrêt complet se voit ainsi |
| `WAIT` | Une étape retenue une seconde ou plus : lot en file ou en pause, votants ou copies qui ne répondent pas, destination muette, nouvel essai après une erreur du cluster |
| `FAILURE` | Des tentatives en échec : leur nombre, la dernière, la cause et la classe de l’exception |
| `CANCELLATION` | Le membre à qui l’annulation a été demandée |

- **Consommation.** Une étape Batch donne ses indices calculés et en échec, toutes tentatives comprises. Une étape Dataset
  ou d’export donne, pour sa dernière tentative, les entrées écrites, les tâches et celles relancées, le temps passé dans les
  phases et les octets échangés. `-1` veut dire non mesuré. Le processeur et la mémoire ne sont pas mesurés par étape.
- **Ce que l’exploitation peut lire.** Ni les données, ni les paramètres d’une tâche Java, ni les messages d’exception : le
  message reste dans `status`. Un workflow décrit dans un fichier garde en plus ce fichier et les valeurs de ses
  paramètres, dans `source` : n’y mettez aucun mot de passe.
- **Taille bornée.** Un workflow garde ses 300 derniers événements, et l’étape la plus bavarde perd d’abord les siens.
  `dropped` compte les événements perdus. Des échecs de même cause qui se suivent n’en font qu’un.
- **Précision.** Les heures sont celles du membre qui conduit, et ne reculent jamais. Une attente ou un échec est écrit
  avec la décision suivante, trois secondes plus tard au plus : la perte du conducteur entre les deux l’efface.
- **Avant la 0.11.0.** Un workflow soumis avec la 0.10.0 reste lisible. Ses dates manquantes sont `null`, car cette version ne
  les notait pas.

La page **Workflows** du serveur et de la console montre ces faits : le graphe, la chronologie, ce qui a pris du
temps, la comparaison de deux workflows et le déroulé pas à pas. [La parcourir](../docs/guides/workflows.fr.md#voir-lexécution).

`GET /api/observatory/workflows` donne les mêmes faits, avec le fichier sous `file`, à l’exploitation, et `?id=close-2026-12-24` un seul workflow, avec
les droits du [suivi des lots durables](../legio-server/README.fr.md#jobs-dataset-et-suivi-des-étapes). La liste commence par
les workflows en cours, puis suit l’ordre décroissant des identifiants, 200 au plus. Un membre qui a le service répond :
le serveur et la console n’ont pas besoin de ce module.

### Pannes

- **Perte du membre qui conduit.** Un seul membre conduit un workflow. S’il quitte le cluster, un autre prend le relais
  en quelques secondes. S’il reste mais ne donne plus signe, le relais a lieu après dix secondes. L’ancien ne
  peut alors plus rien décider.
- **Arrêt de tous les membres.** Au retour, les étapes finies gardent leur sortie. Une étape Batch reprend après son
  dernier segment enregistré, 256 indices au plus étant recalculés par lot. Une étape Dataset reprend à son début, et
  de même si le membre qui conduit est perdu. Un export recommence aussi, sans rien écrire deux fois. Vos tâches doivent donc tolérer le rejeu.
- **Tentatives d’une étape Dataset.** Chaque tentative écrit dans une map à elle. La première complète est publiée,
  les autres restent sans effet. Un calcul dont le conducteur a disparu peut donc aller à son terme : personne ne
  lit ses lignes.
- **Votant absent.** Un workflow accepté continue avec les deux autres. Une nouvelle soumission attend son retour.
- **Mise à jour.** Un workflow commence et finit avec la même version de Legio et la même version majeure de Java.
  Finissez-le ou annulez-le avant.

Publier la sortie d’une étape demande une place de calcul sur chaque membre. Des tâches très longues sur toutes les
places retardent donc les étapes suivantes. La publication d’une étape Dataset fait aussi passer toute sa sortie par
le membre qui conduit : gardez les gros volumes dans le dataset et rendez des agrégats.

## Effacer un workflow

Legio garde sur disque tout ce qu’un workflow a écrit, même une fois terminé : sa définition, son état et la sortie de
chaque étape en deux exemplaires, la copie figée lue par les étapes suivantes et la map donnée par `status`. Copiez les
sorties à garder, puis effacez-le.

```java
if (workflows.status("close-2026-12-24").state().terminal()) {
    workflows.forget("close-2026-12-24");
}
batches.clean(Duration.ofDays(7)); // le code et les entrées que plus rien n’utilise
```

| Effacé par `forget` | Laissé |
| --- | --- |
| L’état et la définition du workflow | Le code et les entrées figés, et les plans des lots, jusqu’au prochain [`clean`](../legio-batch/README.fr.md#nettoyer) |
| Les lots des étapes, leurs segments et leurs résultats, les lignes des tentatives | Les lignes exportées et la marque de l’export : elles sont dans la destination |
| Les maps de sortie et les copies figées des étapes | Les maps de votre application |

Un appel coupé par un arrêt laisse le workflow inconnu de `status`, ou intact. Rien ne reprend l’effacement tout seul :
refaites l’appel, depuis tout membre. Soumettre à nouveau l’identifiant le termine aussi. Ce que
l’arrêt a coupé dans la suppression d’un gros objet part au prochain `clean`.

Si un membre s’arrête au milieu d’une soumission pendant qu’un autre appel supprime le même workflow, l’identifiant peut
rester pris par un workflow qui n’a jamais commencé. `submit` répond alors toujours `forgotten meanwhile` : appelez
`forget`, puis soumettez à nouveau.

### Réutiliser l’identifiant

L’identifiant redevient libre, pour la même définition ou pour une autre. Toutes les étapes sont recalculées :
rien de l’ancien workflow n’est réutilisé, même si un de ses calculs finit en retard sur un membre.

La destination d’un export, elle, n’oublie rien :

- **Même étape d’export**, avec le même code, les mêmes entrées et les mêmes paramètres : l’export garde son identifiant. La
  destination reconnaît qu’elle a déjà les lignes et n’en écrit aucune. L’étape est `SUCCEEDED`, même si les lignes déjà
  présentes ont été modifiées à la main. Pour exporter une seconde fois, prenez un autre identifiant de workflow.
- **Étape changée**, ou une étape dont elle dépend : c’est un autre export. Les lignes s’ajoutent à celles de l’ancien.
  Supprimez d’abord celles-ci si votre table ne doit garder que le dernier calcul.

## Repartir d’une sauvegarde

Une [sauvegarde des maps](../legio-batch/README.fr.md#sur-des-machines-vierges) contient les étapes finies et l’avancement
des lots, mais pas l’état du workflow. Sur des machines vierges, restaurez-la depuis un seul membre, puis soumettez à nouveau
chaque workflow inachevé, avec la même définition et le même identifiant.

```java
node.restoreMaps(Path.of("/sauvegardes/soir"));
DurableBatches.on(node, "risk-objects").recover(); // les lots qui ne viennent pas d’un workflow
workflows.submit(close);
```

| Au moment de la sauvegarde | Après la soumission |
| --- | --- |
| Étape finie | Sa sortie est reprise, rien n’est recalculé |
| Étape Batch en cours | Elle reprend après le dernier segment présent dans la sauvegarde |
| Étape Dataset en cours, ou étape pas encore lancée | Elle est calculée depuis son début |
| Export fait après la sauvegarde | Il est refait sous le même identifiant : la destination reconnaît les lignes et n’en ajoute aucune |
| Workflow terminé | Une nouvelle soumission rend vite le même résultat. Sans elle, ses sorties restent dans leurs maps, mais `status` rend `null` |
| Workflow en échec ou annulé | Sa fin est perdue. Un lot annulé le reste et fait échouer son étape : appelez `forget` avant de soumettre à nouveau |

Ce qui n’est **pas** garanti :

- **Un calcul qui change à chaque passage.** Un résultat perdu est recalculé, alors que la destination garde les
  lignes du premier calcul. Les deux ne sont égaux que si vos tâches rendent toujours la même chose pour les mêmes entrées.
- **Une base restaurée elle aussi.** Si elle date d’avant l’export mais que le cluster a gardé l’étape finie, rien ne le
  refait. Effacez le workflow et soumettez-le à nouveau.
- **Deux clusters en marche.** Arrêtez l’ancien avant de restaurer : rien ne les empêche de calculer le même workflow.
- **Un retour en arrière.** Restaurer une sauvegarde dans le cluster qui l’a faite n’annule rien : les valeurs les plus
  récentes restent, et un workflow effacé ne revient pas.

`recover` relance aussi les lots des étapes en cours. Si vous ne voulez pas reprendre un workflow présent dans la
sauvegarde, effacez-le : `forget` arrête ses lots, même s’il n’a plus d’état.

## Ce qui est refusé

Chaque méthode du constructeur refuse aussitôt une étape invalide par une `IllegalArgumentException`, qui nomme l’étape
et dit quoi changer. Les mêmes contrôles sont refaits sur la définition relue depuis ses octets.

| Refus | Correction |
| --- | --- |
| Lambda ou classe ordinaire comme tâche | Un record nommé qui implémente `BatchTask`, `DatasetTask` ou `ExportTask` |
| Type brut ou variable de type, dans le résultat ou dans un `Output` | Les types réels |
| Type attendu différent de celui que donne l’étape lue, même caché par une conversion | Le type exact, sans `?` : `Output<String, Position>` |
| `Output` d’un autre constructeur | Celui que ce constructeur a rendu |
| `Output` rangé dans un autre objet | Un composant du record par `Output`, ou un composant `List<Output<K, V>>` quand leur nombre varie |
| Cycle, étape inconnue (définition relue) | Le message donne le chemin du cycle |
| Nom déjà pris, ou autre chose que 1 à 64 lettres, chiffres, `_` ou `-` (100 pour le workflow) | Un autre nom |
| `DataSource` ou `DataSink` dans une tâche : la définition est gardée sur disque, avec leurs identifiants de connexion | Ouvrir la source dans `plan` par [`in.read(…)`](#lire-des-données-hors-du-cluster) ou charger les données dans une map figée, et écrire les résultats par une [étape d’export](#exporter-un-résultat) |
| Destination dont le nom n’a pas 1 à 40 minuscules, chiffres, `.`, `_` ou `-`, ou cible vide ou de plus de 4 000 caractères | Un autre nom, une cible plus courte |
| Paramètre non sérialisable | `Serializable`, ou un champ `transient` |
| `HashSet`, `HashMap`, `Set.of` ou `Map.of` de plus d’un élément, dont l’ordre varie d’une JVM à l’autre | `List`, `TreeSet`, `TreeMap` ou leurs variantes `Linked` |
| Plus de 1 Mio de paramètres par étape, 1 000 entrées et étapes, ou 16 Mio en tout | Mettre les données dans une map figée et la lire comme entrée |

À la soumission s’ajoutent les refus d’un lot durable (membre qui ne garderait pas les données, votant absent, classe
absente des JAR, entrée jamais figée) et un membre de calcul sans `Workflows.COORDINATION`, ou sans
`Datasets.SERVICE` et les destinations nommées si le workflow a une étape Dataset ou d’export.

Une étape Dataset échoue à l’exécution, sans nouvelle tentative, dans ces cas :

| Cause | Correction |
| --- | --- |
| Une clé vient plusieurs fois | `reduceByKey` ou `groupByKey` avant de rendre le dataset |
| Une clé ou une valeur `null` | Écarter ces entrées |
| `plan` rend `null` | Rendre un dataset, vide au besoin |
| `cache()` dans `plan` | L’enlever : la copie resterait en mémoire après l’étape |

`plan` et `rows` décrivent le calcul sans le lancer : n’y appelez ni `collect`, ni `count`, ni `write`.

**Mots de passe.** Tous les paramètres d’une tâche sont écrits sur disque avec la définition. Legio ne reconnaît pas un
mot de passe donné dans un `String` : n’en mettez jamais. Lisez-le sur le membre au moment du calcul, par exemple dans
une variable d’environnement.

Si votre application est un module Java, ouvrez le paquet de vos tâches à `io.fginc.legio.workflow`, sauf si le record est public
dans un paquet exporté.

## Clés des étapes

`close.steps()` donne les entrées et les étapes, chacune après celles qu’elle lit, avec sa clé. La clé est le SHA-256 de
tout ce dont le résultat dépend : le code figé, les paramètres, la plage, la tolérance et les crédits, la destination et la cible, le contenu des
entrées et les clés des étapes lues. La même définition donne les mêmes clés dans toutes les JVM.

- Changer une entrée ou un paramètre change la clé de l’étape concernée et de celles qui en dépendent, pas des autres.
- Changer un JAR change la clé de toutes les étapes.
- L’identifiant du workflow et l’ordre de déclaration ne comptent pas. Renommer une étape change la clé de celles qui la lisent.
