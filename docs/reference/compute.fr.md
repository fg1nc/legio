[Guide de Legio](../README.fr.md) / [Référence](../REFERENCE.fr.md) · [English](compute.md)

<!-- À garder synchronisé avec compute.md. -->

# Calcul

Les tâches distribuées, les jobs répliqués, le calcul détaché et les langages acceptés.

## Calcul distribué

Pour un membre embarqué, ajoutez [`legio-compute`](../../legio-compute/README.fr.md) et
activez le moteur avec `LegioConfig.builder().service(ClusterExecutor.SERVICE).build()`.
Le serveur et la console activent Dataset, qui demande aussi le calcul.
Pour utiliser seulement `legio.compute().query(...)` ou `legio.applications()`,
la présence du module suffit. Elle ne rend pas le membre éligible à l’exécution des tâches.
Pour les jobs nommés, activez le service sur tous les membres de données.

`legio.executor()` exécute des tâches sur les membres du cluster. Il n'y a pas de driver : n'importe
quel membre, « lite » compris, soumet une tâche et suit son résultat. Une tâche est un `Mandatum<R>`,
une lambda sérialisable qui reçoit un `TaskContext` (le nœud qui l'exécute, ses maps).

```java
ClusterExecutor executor = legio.executor();

CompletableFuture<Integer> n = executor.submit(ctx -> ctx.map("orders").size());   // un exécuteur disponible
CompletableFuture<Member> m = executor.submitToMember(member, TaskContext::member); // ce membre-là
Map<Member, CompletableFuture<String>> all = executor.broadcast(ctx -> ctx.member().host());
Map<Member, CompletableFuture<String>> some = executor.submitToMembers(List.of(first, second), ctx -> ctx.member().host());

// Sur le primaire de la clé : la lecture et l'écriture de la clé ne passent pas par le réseau.
CompletableFuture<Order> o = executor.submitToKeyOwner("orders", "A-42",
        ctx -> ctx.<String, Order>map("orders").get("A-42"));

// Les clés dont ce membre est primaire, lues dans sa mémoire : par exemple dans une tâche diffusée.
CompletableFuture<Integer> local = executor.submitToMember(member, ctx -> ctx.map("orders").localKeySet().size());

// Map/reduce : la fonction tourne sur le primaire de chaque partition, sans transférer les entrées ;
// les résultats par partition sont combinés ici.
PartitionMapper<String, Integer, Long> sum = entries -> entries.mapToLong(Map.Entry::getValue).sum();
long total = executor.aggregate("scores", sum, Long::sum).join();
```

- **Placement.** `submit` répartit les tâches entre les exécuteurs annoncés, y compris les
  membres « lite » actifs. `submitToKeyOwner` exige que le primaire dispose du calcul.
  Une agrégation préfère le primaire et peut lire ses entrées à distance.
- **Exécution.** Chaque tâche tourne sur son propre thread virtuel, jamais sur un thread du transport ;
  au plus `LEGIO_TASK_CONCURRENCY` tâches à la fois par nœud, les autres attendent leur tour. Quand
  tous les créneaux sont pris, les files en attente passent à tour de rôle : une par dataset ou par
  lot, et une pour l'ensemble des appels simples (`submit`, `submitToMembers`, `aggregate`, `broadcast`) d'un même membre.
  Une tâche qui attend une sous-tâche avec `get()` ou `join()` rend son créneau pendant l'attente. Ce
  n'est pas le cas avec `CompletableFuture.allOf` : attendez alors chaque future séparément.
- **Pannes.** Si le membre qui exécute une tâche quitte le cluster (crash ou arrêt), `submit` la
  relance sur un autre membre et `submitToKeyOwner` sur le nouveau primaire de la clé : une tâche
  s'exécute **au moins une fois**, et deux fois si son membre n'était que coupé du réseau ; rendez-la
  idempotente. `submitToMember`, `submitToMembers` et `broadcast` échouent pour ce membre au lieu de déplacer la tâche.
- **Pas d'attente sans fin.** Le membre qui a fini une tâche renvoie son résultat jusqu'à ce que
  l'appelant le reçoive, et l'appelant demande où en est la tâche quand il n'en a pas de nouvelles
  depuis `callTimeout`. Si le membre ne connaît plus la tâche (il a redémarré), ou ne répond plus
  depuis `operationTimeout` tout en restant dans le cluster (lien coupé), la tâche est relancée
  ailleurs, ou, pour `submitToMember`, `submitToMembers` et `broadcast`, le future échoue avec une
  `UnknownOutcomeException` : la tâche a pu s'exécuter.
- **Map/reduce exact.** `aggregate` envoie une sous-tâche par membre de données, pour les partitions
  dont il est primaire. Un membre ne rend que les partitions dont il est resté primaire du début à la
  fin du calcul ; les résultats sont rangés par numéro de partition, le premier gagne, et les
  partitions manquantes sont recalculées sur leur nouveau primaire. Aucune partition n'est comptée
  deux fois ni oubliée, même si un nœud tombe pendant le calcul.
- **Agrégation détachée.** Pour que le cluster additionne aussi les sous-totaux après
  l’arrêt du client, soumettre `JobDefinition.of(Mandatum.aggregate("scores", sum, Long::sum))`
  avec [`submitDetached`](#calcul-détaché). Le réducteur et ses captures voyagent avec la tâche.
  Voir [le guide de calcul](../guides/compute.fr.md).
- **Erreurs, délais, annulation.** Une exception levée par la tâche fait échouer le `CompletableFuture`
  avec cette exception. Sans membre qui accepte la tâche avant `operationTimeout`, il échoue avec une
  `LegioException`. Annuler le future (`cancel`) ou le terminer autrement (`orTimeout(30, SECONDS)`)
  interrompt la tâche sur son membre, au mieux.
- **Classes.** Les tâches sont copiées par sérialisation Java, même avec
  `LEGIO_JAVA_SERIALIZATION=false` (ce réglage ne concerne que les valeurs) : tout ce qu'elles
  capturent doit être `Serializable`, et leurs classes doivent être présentes sur chaque membre (c'est le cas en mode
  embarqué, où chaque membre est l'application elle-même). Les résultats passent par le `Serializer`
  configuré. Pour fournir des classes à la demande, voir `applications()` ci-dessous.

### Exécuter une tâche sur un groupe de membres

`submitToMembers` exécute la tâche une fois sur chaque membre d’un groupe. Le groupe est une collection de membres, ou
un sélecteur qui lit ce que chaque exécuteur publie sur lui-même.

```java
// Sur les membres du groupe, une fois démarrés. L’attribut dure autant que leur processus.
legio.setMemberAttribute("role", "pricing");

// Sur n’importe quel membre, « lite » compris.
Map<Member, CompletableFuture<Integer>> prices = legio.executor().submitToMembers(
        info -> "pricing".equals(info.attributes().get("role")),
        ctx -> ctx.map("prices").localKeySet().size());

for (var answer : prices.entrySet()) {
    try {
        System.out.println(answer.getKey() + " : " + answer.getValue().orTimeout(30, TimeUnit.SECONDS).join());
    } catch (CompletionException failed) {
        if (failed.getCause() instanceof UnknownOutcomeException) {
            System.out.println(answer.getKey() + " : la tâche a pu s’exécuter");
        } else {
            System.out.println(answer.getKey() + " : " + failed.getCause());
        }
    }
}
```

Le sélecteur est un `Predicate<MemberInfo>` : il peut aussi lire `info.topology()` (zone, rack, hôte) ou
`info.member().lite()`, pour ne garder que les membres de données par exemple. Il s’exécute dans la JVM appelante et ne voyage pas.

| Cas | Ce qui se passe |
|---|---|
| Moment du choix du groupe | Une seule fois, avant le retour de l’appel. Un membre qui arrive ou change d’attribut ensuite n’est pas ajouté, un membre qui part n’est pas remplacé |
| Membres proposés au sélecteur | Les exécuteurs annoncés, comme pour `broadcast`. Un attribut met quelques périodes de sonde (`probeInterval`) à atteindre les autres membres |
| Membre donné deux fois | Une exécution, un future |
| Collection vide, ou aucun membre accepté | Map vide, comme `broadcast` sans exécuteur. Rien n’est envoyé |
| Membre inconnu, déjà parti, en maintenance ou sans calcul | Son future échoue avec une `LegioException` : la tâche n’y a jamais démarré. Les autres l’exécutent |
| Membre qui part après avoir accepté la tâche | Son future échoue avec une `UnknownOutcomeException` : la tâche a pu s’exécuter. Elle n’est pas déplacée |
| Membre qui n’accepte pas la tâche avant `operationTimeout` | `LegioException` si la tâche n’est jamais partie, `UnknownOutcomeException` si une acceptation a pu se perdre |
| Exception levée par la tâche | Elle fait échouer le future de ce seul membre |
| Délai ou annulation d’un future | Interrompt la tâche sur ce seul membre, au mieux |

Si le réseau perd l’acceptation d’un membre, l’appelant lui renvoie la tâche : rendez-la idempotente.
`submitToMember` et `broadcast` gardent leur simple `LegioException` pour un membre qui part.

**Depuis Nuntius.** Le client HTTP n’a pas de groupe. `client.compute().execute(task, destination)` exécute une classe
déjà déployée, avec le jeton opérateur, sur un exécuteur (`ANY`), sur tous (`ALL`), sur un membre de données
désigné par son identifiant (`MEMBER`) ou sur le primaire d’une clé (`KEY`). Pour quelques membres de données,
lisez leurs identifiants dans `client.observe().clusterInfo()`, qui ne donne pas les attributs, puis appelez
`MEMBER` pour chacun : le client reçoit alors chaque résultat ou erreur séparément. Avec `ALL`, un membre qui
échoue fait échouer tout l’appel.

### Exécuter des tâches Java avec ExecutorService

`legio.executorService()` crée un adaptateur indépendant qui répartit des `Callable` et
des `Runnable` sur les membres de données. Le même code métier peut recevoir un exécuteur
Java local ou celui de Legio. La [démo](../../legio-examples/src/main/java/io/fginc/legio/examples/compute/ExecutorServiceDemo.java)
compare les prix calculés en local et dans deux autres JVM avec `./gradlew demo -Pdemo=executor-service`.

```java
record Prix(int quantite, long centimes) implements Callable<Long>, Serializable {
    public Long call() {
        return quantite * centimes;
    }
}

try (ExecutorService service = legio.executorService()) {
    Future<Long> prix = service.submit(new Prix(3, 80));
    long total = prix.get(10, TimeUnit.SECONDS); // 240
}
```

- **Transport.** La tâche et les objets capturés doivent être sérialisables en Java.
  Une lambda ordinaire typée `Callable` ou `Runnable` ne suffit pas. Pour une lambda,
  utilisez par exemple `(Callable<Long> & Serializable) () -> 240L`. Installez les classes
  sur tous les membres et autorisez les classes applicatives avec `javaSerializationAllow`.
  Les résultats passent par le sérialiseur du membre. Dans `submit(runnable, résultat)`,
  la valeur fournie par le client reste locale.
- **Refus et erreurs.** Une capture non sérialisable provoque une `RejectedExecutionException`
  avant tout envoi, y compris pour un lot. Le client ne lance jamais la tâche en secours.
  Une classe absente ou refusée par le membre peut encore faire échouer le calcul à distance.
  `submit` rend l’erreur accessible par `Future.get()` et `execute` la journalise.
  Comme avec `ClusterExecutor.submit`, une panne peut entraîner plusieurs exécutions.
- **Lots.** `invokeAll` rend les résultats dans l’ordre des tâches. `invokeAny` rend
  le premier succès et demande l’arrêt des tâches restantes. Les variantes avec délai
  incluent le temps de préparation du lot. Les tâches sont toutes sérialisées avant
  le premier envoi, donc découpez les lots volumineux.
- **Annulation.** Un délai dépassé sur `Future.get` termine seulement l’attente.
  `cancel(false)` laisse une tâche démarrée poursuivre son travail. `cancel(true)` et
  `shutdownNow()` demandent une interruption à distance, sans garantie d’arrêt immédiat.
  Le code de la tâche doit coopérer et ses éventuels effets de bord peuvent subsister.
- **Fermeture.** Chaque `Future` appartient à la JVM cliente. `shutdown()` refuse les
  nouvelles tâches et laisse finir les appels acceptés. `awaitTermination` observe la fin
  des attentes locales. `close()` attend leur fin en laissant le nœud et les autres
  adaptateurs actifs. Les mécanismes qui fabriquent leurs propres tâches internes,
  comme `CompletableFuture.supplyAsync`, doivent garder un exécuteur local.

## Jobs répliqués et services

```java
var jobs = legio.jobs();
boolean created = jobs.submitPlan("invoice-42", ctx -> 40, (ctx, subtotal) -> (int) subtotal + 2);
// Depuis tout membre, y compris après le départ de celui qui a soumis le job
var status = jobs.status("invoice-42");
if (status != null && status.state() == ClusterJobs.State.SUCCEEDED) {
    Object total = jobs.result("invoice-42");
    jobs.remove("invoice-42");
}
```

- `submit(id, task)` enregistre une tâche, `submitPlan(id, first, steps...)` enregistre aussi
  les étapes suivantes. Chaque transition réplique le résultat intermédiaire avec le reste du plan.
  Les identifiants sont communs aux jobs, services et tâches périodiques. Une nouvelle inscription
  renvoie `false` tant que le nom est pris. Les résultats restent en mémoire jusqu'à `remove`,
  ou jusqu'à la fin de la [conservation des jobs terminés](#retirer-les-jobs-terminés) si vous en réglez une.
- Une étape en cours peut être rejouée si son primaire tombe. Rendez ses effets idempotents.
  La reprise suppose une copie survivante. L'arrêt de tous les membres perd la file.
  Les appels ordinaires à `executor()` restent liés à leur appelant.
- `schedule("pulse", "*/5 * * * * *", task)` déclenche une tâche toutes les cinq secondes.
  Cron numérique en UTC, secondes facultatives en tête, puis minute, heure, jour, mois,
  jour de semaine (dimanche 0 ou 7). Listes, plages et pas sont acceptés.
  Les échéances en retard passent l'une après l'autre. Pour un délai ou une période, voyez
  les [tâches différées et périodiques](#tâches-différées-et-périodiques).
- `service(name, task)` fait tourner une tâche longue sur le primaire du nom, sur son propre
  thread virtuel. Elle doit s'arrêter sur interruption. Une tâche qui revient est relancée.
  `remove` demande l'arrêt et libère le nom. L'unicité suppose une vue commune du cluster.
  Pendant une coupure réseau, chaque côté peut exécuter son propre service ou sa propre échéance.

### Retirer les jobs terminés

Par défaut, un job terminé reste inscrit avec son résultat jusqu'à un appel à `remove`. Les jobs que personne ne retire
prennent donc de plus en plus de mémoire. Pour les borner, réglez la durée pendant laquelle le cluster garde un job après sa
fin, par exemple 7 jours :

```java
import io.fginc.legio.compute.api.ComputeOptions;

LegioConfig.builder().option(ComputeOptions.JOB_RETENTION, Duration.ofDays(7));   // ou LEGIO_JOB_RETENTION_MS=604800000
```

- **Ce qui part.** Les jobs réussis, en échec ou annulés, y compris les tâches différées. Le retrait fait ce que fait
  `remove` : le résultat disparaît, `status` renvoie `null` et l'identifiant est libre.
- **Ce qui reste.** Tout ce qui attend, s'exécute ou est en pause, les services, et les tâches périodiques, même annulées.
  Un [lot durable](../../legio-batch/README.md) aussi, jusqu'à ce que vous le retiriez ou l'oubliiez. Un job détaché dont
  le `retainResultFor` est plus long reste jusqu'à l'expiration de son résultat.
- **Quand.** La durée compte à partir de la fin du job, à l'horloge du membre qui l'a enregistrée. Cette heure fait partie
  de l'inscription : la panne ou le redémarrage d'un membre n'y change rien. Gardez les horloges synchronisées. Chaque
  membre retire au plus 50 jobs toutes les 0,2 s : la première fois, un gros retard se résorbe peu à peu.
- **Demandes répétées.** Une fois le job retiré, la même demande en lance un nouveau. Choisissez une durée plus longue que
  celle pendant laquelle un client peut répéter sa demande ou lire son résultat.
- **Même valeur partout.** Chaque membre applique sa propre valeur aux jobs dont il est primaire. Avec des valeurs
  différentes, un job ne part jamais avant la plus courte. Un membre sans ce réglage ne retire rien.

Les [métriques](observability.fr.md) `legio_jobs_registered` et `legio_jobs_finished` montrent la taille du registre.

### Tâches différées et périodiques

`schedule(id, when, task)` inscrit une tâche que le cluster lance lui-même. `Schedule` dit quand. Le membre qui
l'inscrit peut partir : un autre exécute la tâche tant qu'une copie de l'inscription reste.

```java
Mandatum<Integer> close = ctx -> ctx.map("orders").size();
jobs.schedule("close", Schedule.cron("0 1 * * *"), close);                  // 01:00 UTC
jobs.schedule("rates", Schedule.fixedRate(Duration.ofSeconds(30)), close);  // now, then every 30 s
jobs.schedule("sweep", Schedule.fixedDelay(Duration.ofMinutes(5)), close);  // now, then 5 min after each end
jobs.schedule("reminder", Schedule.after(Duration.ofMinutes(10)), close);   // once

List<ClusterJobs.ScheduledRun> last = jobs.runs("rates");
jobs.cancel("rates");
```

| Mode | Échéances | Une exécution dure trop longtemps, ou le cluster était arrêté ou en retard |
|---|---|---|
| `after(delay)` | Une seule | Elle s'exécute en retard |
| `cron(expression)` | Le calendrier, en UTC | Chaque échéance manquée s'exécute, dans l'ordre |
| `fixedRate(initialDelay, period)` | La première, puis une par période | Chaque échéance manquée s'exécute, dans l'ordre |
| `fixedDelay(initialDelay, delay)` | Le délai compte à partir de la fin de l'exécution précédente | Rien à rattraper |

Une période ou un délai entre deux exécutions va de 1 s à 3 650 jours. Les heures viennent des horloges des membres :
gardez-les synchronisées. Une tâche démarre à environ 0,2 s de son échéance quand son membre a un créneau libre.

La même tâche, inscrite à 10:00:20 avec une minute dans chaque mode. Sa première exécution dure 2 min 30 s, les autres 1 s :

| Exécution | `cron("* * * * *")` | `fixedRate` | `fixedDelay` |
|---|---|---|---|
| 1 | échéance 10:01:00, finit à 10:03:30 | échéance 10:01:20, finit à 10:03:50 | échéance 10:01:20, finit à 10:03:50 |
| 2 | échéance 10:02:00, démarre à 10:03:30 | échéance 10:02:20, démarre à 10:03:50 | échéance et départ 10:04:50 |
| 3 | échéance 10:03:00, démarre à 10:03:31 | échéance 10:03:20, démarre à 10:03:51 | échéance et départ 10:05:51 |
| 4 | à l'heure à 10:04:00 | à l'heure à 10:04:20 | échéance et départ 10:06:52 |

Le calendrier garde les minutes rondes, la fréquence garde la seconde de l'inscription, et le délai laisse toujours une
minute de repos. Pour le voir, lancez `./gradlew demo -Pdemo=schedules`.

Après un long arrêt, une période courte laisse beaucoup d'échéances à rattraper, environ trois par seconde. Quand une
exécution manquée n'a pas de valeur, choisissez `fixedDelay`.

Ce que le cluster promet :

- **Pas de chevauchement.** Tant que les membres se voient, une inscription ne s'exécute jamais deux fois en même temps.
- **Échec de la tâche.** L'erreur est notée et la planification continue. Le `ScheduledExecutorService` du JDK, lui,
  s'arrête. Pour s'arrêter après une erreur, appelez `cancel` depuis la tâche.
- **Perte du membre qui exécute la tâche.** Une tâche différée recommence sur un autre membre. Une tâche périodique passe à
  l'échéance suivante, et l'exécution perdue porte `Runner lost after claim`.
- **Pas exactement une fois.** Une exécution peut se répéter : pendant une coupure réseau chaque côté suit sa propre
  planification, et un membre déclaré mort travaille peut-être encore. Une échéance peut aussi se perdre, quand son membre
  s'arrête avant le démarrage. Rendez la tâche idempotente, par exemple avec l'échéance comme clé.
- **Annulation.** `cancel(id)` interrompt l'exécution en cours, au mieux, empêche les suivantes et
  garde l'identifiant, l'état et les dernières exécutions. `remove(id)` oublie tout et libère l'identifiant. Une
  planification annulée d'un côté d'une coupure reste annulée au retour du réseau.
- **Ce qui est gardé.** `status(id)` donne l'état, la prochaine échéance et la dernière erreur. `runs(id)` donne les
  10 dernières exécutions d'une tâche périodique avec leur échéance, leur début, leur fin, leur membre, leur résultat et
  leur erreur. Un résultat de plus de 4 Kio est omis, une erreur est coupée à 1 000 caractères. `result(id)` lit le
  résultat d'une tâche différée, 256 Kio au plus.
- **Arrêt de tous les membres.** Les inscriptions vivent en mémoire : refaites-les au démarrage de l'application.
  `schedule` renvoie `false` et ne change rien quand l'identifiant est pris.

[La mise à jour depuis la 0.9.0](../guides/upgrade-0.10.fr.md) arrête tous les membres, donc perd les inscriptions : refaites-les.

**Depuis Nuntius.** Les mêmes modes lancent une classe déjà déployée, avec le jeton opérateur :

```java
Compute compute = legio.compute();
Task total = new Task("billing-v1", "billing.Total");
compute.schedule("rates", Schedule.fixedRate(Duration.ofSeconds(30)), total);
for (ScheduledRun run : compute.runs("rates")) System.out.println(run.dueMillis() + " " + run.error());
compute.cancel("rates");
```

`schedule` avec un `Schedule` demande la capacité `schedule/1` et `runs` demande `schedule-runs/1`. Un serveur plus
ancien les refuse avec une `UnsupportedCapabilityException` et n'inscrit rien. `schedule(id, "0 1 * * *", task)` fonctionne
avec tous les serveurs.

## Calcul détaché

`submitDetached` confie un job au cluster : dès le reçu, la JVM qui soumet peut s'arrêter.

```java
// Le soir. L'identifiant est choisi avant l'appel : il retrouve le job même si le reçu se perd
var calcul = JobDefinition.of(ctx -> ctx.<String, Integer>map("orders").size(), (ctx, n) -> (int) n * 2)
        .retainResultFor(java.time.Duration.ofHours(16))
        .readableBy("matin")            // nodeId des membres qui peuvent suivre et lire
        .controlledBy("exploitation");  // ceux qui peuvent aussi annuler et retirer
JobReceipt recu = legio.jobs().submitDetached("cloture-2026-12-24", calcul);

// Le matin, sur le membre « matin »
var jobs = legio.jobs();
if (jobs.status("cloture-2026-12-24").state() == ClusterJobs.State.SUCCEEDED) {
    Object rapport = jobs.result("cloture-2026-12-24");
}
```

- **Avant le reçu**, le cluster enregistre les étapes avec les objets qu'elles capturent, le soumetteur
  et les droits. Un membre de données attend deux copies confirmées, pour qu'il en reste une après
  son arrêt. Un membre *lite* attend toutes les copies possibles : une seule si le cluster n'a qu'un
  membre de données. Les maps lues par les étapes n'en font pas partie : gardez-les stables.
- **Rejouer la même demande** est toujours sûr et retrouve le même job, en cours ou terminé.
- **Annuler** (`cancel`) est une demande explicite du soumetteur ou d'un contrôleur. Quitter le
  cluster n'annule rien. L'état `CANCELLED` reste visible ; `remove` oublie le job et libère le nom.
- **Avec une [conservation des jobs terminés](#retirer-les-jobs-terminés)**, le cluster fait lui-même ce retrait : une
  demande rejouée ensuite lance un nouveau job.

| Réponse à `submitDetached` | Ce qui est enregistré | Que faire |
|---|---|---|
| Reçu, `created()` vrai ou faux | Le job, par cet appel ou par un précédent | S'arrêter, ou suivre `status(id)` |
| `JobRefusedException`, `CONFLICT` | Rien : l'identifiant a une autre définition, ou désigne un job non détaché, un cron ou un service | Choisir un autre identifiant |
| `JobRefusedException`, `UNAVAILABLE` | Rien : seul membre de données, copies manquantes après `operationTimeout`, `backupCount(0)`, maintenance, cluster en lecture seule, côté suspendu d'une coupure | Corriger ou attendre, puis rejouer |
| `UnknownOutcomeException` | Peut-être le job : réponse perdue ou copies non confirmées | Rejouer la même demande |
| `LegioException` « Cannot serialize » | Rien : une étape capture un objet non sérialisable | Corriger la définition |

Pendant une coupure réseau, seul le côté qui voit plus de la moitié des membres de données poursuit les
calculs détachés. L'autre les montre `SUSPENDED` et les reprend au retour. Avec deux membres de données, une
panne de l'un suspend donc aussi : [prévoyez-en trois](../guides/compute.fr.md#pendant-une-coupure-réseau).

Le résultat final sérialisé tient dans **256 Kio**. Pour une sortie plus grande, renvoyez
une référence `ClusterJobs.MapOutput` vers une map dédiée. Legio vérifie le nombre de lignes
à la publication et à chaque lecture de la référence. La valeur ou la référence expire après
24 h par défaut. `retainResultFor` accepte de 1 ms à 30 jours. L’état `EXPIRED` et les droits
restent visibles des membres autorisés jusqu’à `remove`. Voir la démo `./gradlew demo -Pdemo=publication`.

Deux définitions sont identiques si leurs étapes se sérialisent en mêmes octets, nomment les mêmes
membres et spécifient la même durée de conservation. `Set.of` et `Map.of` changent d'ordre d'une JVM à l'autre : capturez plutôt des listes, des
records, un `TreeSet` ou un `TreeMap`, sinon un client redémarré reçoit `CONFLICT`. Les droits portent
sur le `nodeId` : fixez-le, ou gardez l'identité sur disque, pour les conserver après un redémarrage.
Le cycle de vie complet est dans le [guide du calcul](../guides/compute.fr.md#détacher-un-calcul-de-son-client).

## Tâches durables

Une application soumet une tâche à exécuter dès que possible et peut se déconnecter après le reçu.
Pour un membre embarqué, ajoutez `io.fginc.legio:legio-operations-api` à la version du cluster.
Le client HTTP Nuntius apporte déjà cette dépendance.
`DurableTasks.on(client)` utilise le registre répliqué de `ClusterJobs` et les tâches déployées de
`Compute`. Activez le calcul sur tous les membres de données et gardez le déploiement disponible.
Pour une exécution différée ou périodique, utilisez [la planification](#tâches-différées-et-périodiques).

L’exemple suppose deux clients Java. Le second se connecte au membre dont le `nodeId` est `ops`.
`saveReport` représente l’écriture durable de votre application, dédupliquée par identifiant.

```java
import io.fginc.legio.api.Compute;
import io.fginc.legio.operations.DurableTasks;
import java.time.Duration;
import java.util.List;

String id = "closing-2026-12-24";
var tasks = DurableTasks.on(client);
var receipt = tasks.submitTask(id, new Compute.Task("billing-v1", "billing.Total"),
        List.of("reporting"), List.of("ops"), Duration.ofHours(16));

var other = DurableTasks.on(opsClient);
var status = other.taskStatus(id);
if (status != null && status.state().equals("SUCCEEDED")) {
    Compute.JobResult result = other.readResult(id);
    saveReport(id, result);
    other.releaseResult(id);
}
```

- Choisissez et enregistrez un identifiant unique avant l’envoi. Si le reçu se perd, renvoyez la même
  demande avec le même identifiant, les mêmes droits et la même durée. Le reçu indique `created() == false`
  si la tâche existe déjà. Une fois l’identifiant libéré, une nouvelle soumission relancerait le calcul.
- `taskStatus` donne l’état, le propriétaire et les tentatives. Un identifiant inconnu renvoie `null`.
  La reprise après une panne exige une copie et une majorité de membres de données. Prévoyez trois
  membres pour continuer après une panne. Une tentative peut être rejouée. Rendez ses effets idempotents.
  La réplication en mémoire ne couvre pas l’arrêt simultané de toutes les copies.
- `readResult` lit le résultat sans attendre et sans le retirer. Plusieurs lecteurs peuvent le partager.
  Le résultat est une valeur textuelle, éventuellement nulle, ou une référence à une map. Pour récupérer
  un objet Java sur un membre, utilisez `node.jobs().result(id)`. Les [limites du calcul détaché](#calcul-détaché)
  s’appliquent, dont 256 Kio et une rétention après succès de 24 h par défaut, réglable de 1 ms à 30 jours.
- `cancelTask` demande l’interruption et conserve l’état. `releaseResult` retire une tâche terminée,
  même en échec, annulée ou expirée. Cette opération libère son identifiant et conserve les maps applicatives.
- `takeResult` lit un résultat disponible et retire cette exécution en une opération conditionnelle.
  Dans un cluster connecté, un seul consommateur peut l’obtenir ainsi. **Si la réponse se perd, la
  valeur peut être définitivement perdue.** Vérifiez l’état avant toute reprise. Pour un résultat
  important, préférez la séquence de lecture, sauvegarde puis libération de l’exemple.
- Le client Python a les mêmes six opérations sur `compute()`, de `submit_task` à `release_result`. Une
  réponse perdue lève `SubmissionUnknown` ou `TaskUnknown`.
- Avec Nuntius, les six opérations exigent la capacité `durable-tasks/1` et un jeton opérateur.
  Le serveur applique les droits du membre qui répond. Les lecteurs peuvent suivre et lire.
  Le soumetteur et les contrôleurs peuvent aussi annuler, libérer et retirer le résultat.
  Un serveur ancien refuse ces appels avec `UnsupportedCapabilityException`. Aucune classe
  applicative n’est transmise par ces appels.

## Code et langages

- `legio.applications().deploy("billing-v1", classes)` reçoit les octets de chaque fichier
  `.class` par nom binaire, dépendances applicatives comprises. Déployez un identifiant
  distinct par version. Passez `legio.applications().task("billing-v1", "billing.Total")`
  à l'exécuteur pour lancer un `Mandatum` à constructeur public sans argument.
  `legio.applications().processor("billing-v1", processor)` fait de même pour un
  `EntryProcessor` : le primaire le résout dans les classes de l'application.
  `legio.applications().mapper("billing-v1", mapper)` enveloppe un `PartitionMapper` pour
  `executor().aggregate` : chaque primaire le résout dans l'application et y lit aussi les valeurs
  de la map, dont la classe peut donc être livrée avec l'application. `deploy` refuse les classes de
  `java.*` et des paquets du cœur (`io.fginc.legio`, `io.fginc.legio.api`, `io.fginc.legio.spi`, `io.fginc.legio.internal`).
  Chaque membre qui exécute du code d'une application garde son chargeur jusqu'à son retrait.
  Les résultats doivent être lisibles par le sérialiseur du destinataire. Le code a les droits du
  processus.
- `legio.applications().list()` donne les applications déployées (`Application` : identifiant,
  nombre de classes, octets, date de déploiement), triées par identifiant ; elle lit tous les
  bundles, c'est un outil d'exploitation. `undeploy("billing-v1")` retire une application
  (`false` si l'identifiant est inconnu) : le membre qui retire lâche aussitôt son chargeur, les
  autres dès que l'événement de map leur parvient (quelques millisecondes, sans attente ni
  scrutation). Une tâche déjà lancée finit avec ses classes ; une tâche qui démarre ensuite échoue
  avec `LegioException: Application not deployed: billing-v1`. L'identifiant redevient libre.
  `retain("billing-", 2)` garde les deux versions les plus récentes du préfixe et retire les
  autres : le plus récent est le dernier déployé selon l'horloge logique hybride du membre qui
  déploie (une version déployée après une autre que ce membre connaissait passe toujours après),
  pas le plus grand identifiant. Le préfixe ne doit couvrir qu'une famille d'applications :
  `retain("app-", 1)` retire aussi `app-tools-v3`. Côté opérateur : commandes `apps` et
  `undeploy <id>` de la console et de `legio`, routes `GET /applications` et
  `DELETE /applications/<id>` de `legio-server` (jeton opérateur). La console ne garde que sa
  version courante (voir [`legio-console`](../../legio-console/README.fr.md#commandes)).
- `Mandatum.script(runtime, source, input)` accepte un `io.fginc.legio.spi.TaskRuntime`.
  [`legio-python`](../../legio-python/README.fr.md), ajouté aux membres exécutants, fournit `GraalPython`
  et `ArrowPython`. Réservez ces fonctions à du code de confiance.
- `Nuntius.connect(URI.create("http://localhost:8080"))` ouvre un client de `legio-server`
  pour les [maps typées](../../legio-api/README.fr.md#maps-typées), la réplication et les [services](../../legio-api/README.fr.md#services), sans rejoindre le cluster.
  Fermez le client avec un bloc try-with-resources.

La [démo Arrow](../examples/demos.fr.md#cpython-et-arrow) requiert un environnement CPython.
