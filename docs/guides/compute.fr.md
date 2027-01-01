[Guide de Legio](../README.fr.md) / Calcul · [English](compute.md)

<!-- À garder synchronisé avec compute.md. -->

# Compter les commandes par ville

Vous pouvez démarrer le calcul depuis un membre de l’application, y compris un membre léger. Le coordinateur d’un job prépare le travail, suit les tâches et rassemble les résultats utiles. Il n’y a pas de processus pilote permanent à déployer séparément.

| Besoin | API | Exemple |
| --- | --- | --- |
| Exécuter une tâche près d’une clé | `legio.executor()` | `submitToKeyOwner` pour lire et traiter une commande sur son primaire |
| Traiter un ensemble fini | `Datasets.on(legio)` | Totaliser les commandes de chaque ville |
| Mettre à jour un résultat en continu | `Streams.on(legio)` | Compter les commandes par ville et par minute |

## Essayer un Dataset en Java

Dans un nouveau terminal, à la racine du dépôt, préparez les modules et un répertoire temporaire. L’installation du serveur réunit ici le cœur et `legio-dataset`. Dans votre application, [ajoutez-les comme dépendances](modules.fr.md#calcul).

```bash
./gradlew :legio-server:installDist
cp_legio="$PWD/legio-server/build/install/legio-server/lib/*"
atelier="$(mktemp -d)"
cd "$atelier"
```

Enregistrez le fichier `Commandes.java` dans ce répertoire.

```java
import io.fginc.legio.LegioConfig;
import io.fginc.legio.LegioNode;
import io.fginc.legio.dataset.api.Datasets;
import java.util.Map;

public class Commandes {
    public static void main(String[] args) {
        var config = LegioConfig.builder().service(Datasets.SERVICE).environment(System.getenv()).build();
        try (LegioNode legio = LegioNode.start(config)) {
            Map<String, String> commandes = legio.memberMap("commandes");
            commandes.put("A", "Paris");
            commandes.put("B", "Lyon");
            commandes.put("C", "Paris");

            Map<String, Integer> total = Datasets.on(legio)
                    .<String, String>fromMap("commandes")
                    .values()
                    .toKeyed(ville -> ville, ville -> 1)
                    .reduceByKey(Integer::sum)
                    .collectAsMap();

            System.out.println("Paris=" + total.get("Paris") + ", Lyon=" + total.get("Lyon"));
        }
    }
}
```

Compilez et lancez le programme dans le même terminal. Les apostrophes autour de la liste d’autorisation préservent les caractères `$`. Le JDK génère des classes pour les lambdas, que Legio doit aussi pouvoir relire.

```bash
javac -cp "$cp_legio" Commandes.java
LEGIO_BIND_ADDRESS=127.0.0.1 LEGIO_MULTICAST=false LEGIO_CLUSTER_NAME=atelier \
LEGIO_DATA_DIR="$atelier/membre" LEGIO_JAVA_SERIALIZATION_ALLOW='Commandes,Commandes$$Lambda*' \
java -cp ".:$cp_legio" Commandes
```

Résultat attendu, parmi les journaux du membre : **`Paris=2, Lyon=1`**. Ce premier essai exécute le pipeline sur un seul membre. Pour plusieurs membres, rendez vos classes disponibles et autorisez uniquement les classes de confiance sur chaque membre concerné.

## Lire le plan d’exécution

1. `fromMap` décrit les partitions sources. `values` conserve uniquement les villes.
2. `toKeyed` produit un couple ville et compteur initial de 1 par commande.
3. `reduceByKey` additionne les compteurs. Les données d’une même clé se rejoignent par un échange réseau (*shuffle*) si nécessaire.
4. `collectAsMap` déclenche le travail et ramène tous les résultats dans la JVM qui appelle. Si le résultat est grand, préférez `saveToMap` pour le garder distribué. Utilisez `explain()` avant l’action pour examiner le plan.

## Limiter la collecte ou lire progressivement

Avec `collect()`, toutes les lignes doivent tenir dans la JVM qui lance le calcul. Pour accepter au plus 1 000 lignes et 1 Mio de données sérialisées, utilisez `collect(maxRows, maxBytes)`. Les deux plafonds sont inclusifs et s’appliquent à l’ensemble des partitions. Ils doivent être positifs ou nuls.

```java
var villes = Datasets.on(legio).<String, String>fromMap("commandes").values();
try {
    var liste = villes.collect(1_000, 1_048_576L);
    System.out.println(liste.size());
} catch (io.fginc.legio.dataset.api.CollectLimitException e) {
    System.err.println("Plafond dépassé " + e.limit() + " = " + e.maximum());
}
```

Legio compte les octets de chaque valeur et, pour une entrée, de sa clé, hors encadrement du transport. Il vérifie la limite avant de désérialiser la ligne. Les objets Java peuvent occuper davantage de mémoire. En cas de dépassement, l’action échoue avec `ROWS` ou `BYTES` et aucune liste partielle n’est renvoyée ni publiée. `collectAsync` et `collectTracked` acceptent les mêmes plafonds.

Pour traiter les lignes sans constituer de liste, utilisez `visitWhile`. Cet exemple s’arrête à la première commande de Lyon.

```java
boolean toutLu = villes.visitWhile(ville -> {
    System.out.println(ville);
    return !"Lyon".equals(ville);
});
```

Le cluster calcule d’abord toutes les partitions. Le membre appelant lit ensuite le résultat dans l’ordre de `collect()`, un bloc à la fois (256 Kio, ou une seule ligne si elle est plus grande). Le visiteur s’exécute en série sur un thread du job. Renvoyer `false` arrête la lecture et donne `toutLu == false`. Si le visiteur accepte toutes les lignes, même sur un résultat vide, l’action renvoie `true`.

Le moteur libère les blocs, y compris ceux restés à lire, à la fin, à l’arrêt demandé et sur erreur. En cas d’indisponibilité, le nettoyage périodique prend le relais. Une exception du visiteur ou la perte d’un bloc interrompt l’action sans rejouer les lignes déjà traitées. Une lecture qui dépasse la conservation du job terminé (environ dix minutes) risque de perdre les blocs restants. Pour un traitement plus long, enregistrez le résultat avec `saveToMap`.

Avec `visitWhileAsync` ou `visitWhileTracked`, une annulation pendant la visite laisse le rappel en cours se terminer. Une vue `publishing` partage uniquement le booléen de fin de lecture. Le statut de `job(id)` porte sur le calcul distribué, qui peut avoir réussi même si la lecture locale échoue. Consultez le futur ou, pour une action publiée, `outcome(id)`.

## Explorer un résultat sans le collecter en entier

Lancez `./gradlew demo -Pdemo=dataset-actions` pour reproduire cet exemple sur deux membres. Les six partitions contiennent les identifiants de 1 à 24 dans cet ordre.

```java
var ids = Datasets.on(legio).range(1, 25, 6);
var debut = ids.take(5);                  // [1, 2, 3, 4, 5]
var premier = ids.first();                // Optional[1]
boolean vide = ids.isEmpty();             // false
boolean trouve = ids.anyMatch(n -> n == 5); // true après cinq appels
var extrait = ids.sample(4, 42L);         // quatre occurrences avec la graine 42
```

| Action | Lecture sur le membre appelant | Si le résultat est vide |
|---|---|---|
| `take(n)` | S’arrête après les `n` premières lignes dans l’ordre de `collect()`, ou renvoie toutes les lignes si elles sont moins nombreuses. Les doublons sont conservés. | Liste vide |
| `first()` | Lit la première ligne dans le même ordre. Si elle vaut `null`, lève `NullPointerException`. Utilisez `take(1)` pour conserver cette valeur. | `Optional.empty()` |
| `isEmpty()` | S’arrête au premier enregistrement sans décoder sa valeur. | `true` |
| `anyMatch(predicat)` | Teste les lignes dans cet ordre, en série sur le membre appelant, jusqu’à la première correspondance. | `false`, sans appeler le prédicat |
| `sample(n, graine)` | Lit toutes les lignes en une passe et conserve au plus `n` occurrences en mémoire. | Liste vide |

Pour `take` et `sample`, une taille négative lève `IllegalArgumentException`. Une taille nulle renvoie une liste vide sans lancer de calcul. Un prédicat nul lève `NullPointerException`. Les exceptions du prédicat remontent à l’appelant et interrompent la lecture. Chaque action dispose aussi des variantes `Async` et `Tracked`, par exemple `sampleAsync(4, 42L)` et `firstTracked()`.

Le tirage est uniforme, sans remise, parmi les **occurrences**. Deux lignes égales peuvent donc figurer dans l’échantillon. Si la taille demandée couvre toutes les lignes, elles gardent leur ordre. Sinon, chaque nouvelle ligne peut remplacer une ligne retenue au hasard. La liste suit l’ordre des cases de ce réservoir. La même graine reproduit la liste pour la même séquence de lecture. L’ordre d’une map peut varier entre deux calculs.

Chaque action non triviale lance son propre calcul. Comme pour `visitWhile`, les tâches calculent d’abord **toutes les partitions** et déposent les blocs dans le cluster. Une erreur sur la dernière partition peut donc faire échouer `first()`. L’arrêt anticipé économise les lectures et le décodage côté appelant. À la fin de la lecture locale, le moteur libère aussi les blocs non lus. Si le calcul échoue avant cette lecture, le balayage périodique du cluster récupère les blocs partiels. Prévoyez la place pour un bloc en plus du résultat conservé. Le nombre de lignes ne fixe aucune limite en octets.

## Détacher un calcul de son client

`legio.jobs().submitDetached(id, definition)` enregistre un job dans le cluster et rend un reçu. À partir de là, le client peut s’arrêter, même brutalement. La démo `./gradlew demo -Pdemo=detached` le fait avec un client dans sa propre JVM.

```java
var definition = JobDefinition.of(
                ctx -> ctx.<String, Integer>map("paiements").size(),
                (ctx, nombre) -> "Paiements : " + nombre)
        .retainResultFor(java.time.Duration.ofHours(16))
        .readableBy("suivi")
        .controlledBy("exploitation");
JobReceipt recu = legio.jobs().submitDetached("cloture-2026-12-24", definition);
```

```text
submitDetached ──► WAITING ──► RUNNING ──► SUCCEEDED
                      ▲           │ ├────► FAILED      le code ou le stockage du résultat a échoué
                      └───────────┘ └────► CANCELLED   cancel(id), possible aussi depuis WAITING
              étape suivante, ou reprise
```

| État | `status(id)` | `result(id)` | Même demande rejouée |
|---|---|---|---|
| `WAITING`, `RUNNING` | `completedSteps` sur `steps`, membre et tentatives | `IllegalStateException` | Reçu du même job |
| `SUCCEEDED` | Toutes les étapes validées | La valeur | Reçu du même job, rien n’est recalculé |
| `FAILED` | `error` | `JobFailedException` avec l’erreur enregistrée | Reçu du même job, sans nouvelle tentative |
| `CANCELLED` | État conservé | `CancellationException` | Reçu du même job, sans nouvelle tentative |
| `EXPIRED` | Calcul réussi, valeur expirée | `JobResultExpiredException` | Reçu du même job, sans prolongation |
| `SUSPENDED` | Ce côté d’une coupure réseau ne peut pas l’exécuter, `error` nomme les membres manquants | `IllegalStateException` | `JobRefusedException`, `UNAVAILABLE` |
| Retiré par `remove(id)` ou par la conservation des jobs terminés | `null` | `IllegalArgumentException` | Un nouveau job |

- **Droits.** Le soumetteur et les contrôleurs peuvent tout faire. Les lecteurs suivent et lisent. Un autre membre reçoit `SecurityException` et ne voit pas le job dans `registrations()`. Rejouer la demande depuis un nouveau membre rend un reçu, sans lui donner de droit : nommez d’avance dans `readableBy` le `nodeId` du membre qui relira le résultat. Ces contrôles s’adressent à des membres de confiance.
- **Annulation et fin concurrentes.** Une seule des deux transitions est retenue. `cancel` renvoie `true` si le job est annulé, `false` s’il s’est terminé avant. Une étape interrompue peut avoir déjà produit des effets externes.
- **Étapes rejouées.** Si le membre qui exécute tombe, ou redémarre, l’étape en cours recommence depuis son début sur un autre. Les étapes validées sont conservées. Rendez les effets de chaque étape idempotents. Un membre figé puis déclaré mort peut encore exécuter son étape pendant que l’autre la recommence.
- **Résultat.** Le membre qui termine le calcul vérifie la relecture du résultat avant de publier `SUCCEEDED`. Un échec du stockage ou de la validation donne `FAILED`. Les lecteurs doivent disposer des classes et des sérialiseurs du résultat.
- **Limites.** L’arrêt de tous les membres perd le job. Une action Dataset ou `aggregate` lancée hors d’un job reste liée à son appelant.

### Suivre une exécution par UUID

Un nom peut servir à nouveau après suppression. Pour distinguer deux exécutions, utilisez
`legio.jobs().executionId(nom)` avec les mêmes droits que pour `status`. Une nouvelle tentative
ou un changement de membre conserve l’UUID du calcul. Un lot durable repris après l’arrêt de
tous les membres le conserve aussi : il n’émet pas de second `submitted`, et son issue arrive
sous cet UUID. Une nouvelle soumission acceptée après suppression reçoit un autre UUID, comme
un lot durable annulé ou terminé que l’on soumet à nouveau.

Une extension peut implémenter `ServerExtension.executionAudit()` sur chaque membre de calcul.
Elle reçoit un `AdminAction` et l’UUID. L’action `compute.execution` indique `submitted` à
l’acceptation, puis `succeeded`, `failed` ou `cancelled` lors de la confirmation du résultat
global. La suppression d’un calcul encore en cours produit `unknown`. Une suspension temporaire,
l’échec d’une tentative rejouée ou une demande d’annulation refusée ne terminent pas le calcul.

Le statut HTTP vaut zéro. Les événements ne contiennent ni nom métier, ni arguments, ni résultat,
ni message d’erreur. Le suivi concerne les tâches finies de `ClusterJobs`, hors services et tâches
périodiques. Les décisions HTTP restent accessibles séparément via `operationAudit()`.

Le rappel est synchrone et peut être invoqué par plusieurs threads. Rendez la main rapidement.
Un membre émet ses notifications locales dans l’ordre de soumission puis de fin. Entre membres,
regroupez les événements par UUID et prévoyez les doublons et les arrivées dans le désordre.
Une panne entre écriture et notification peut faire perdre un événement. Il n’y a pas de rejeu.

### Reprendre après un arrêt complet

Le détachement protège le calcul contre la déconnexion du client. Si tous les membres peuvent s’arrêter, préparez un lot durable avec `DurableBatches` avant de le lancer. Activer la persistance des maps ne suffit pas à rendre durable un job soumis avec `submitDetached`.

1. Configurez la persistance sur chaque membre de données et chaque votant. Le lot conserve une copie des JAR et des entrées avant son acceptation.
2. Après le redémarrage, attendez que toutes les partitions soient disponibles. Un lot en cours repart après le dernier segment validé, sous le même UUID d’exécution. Un lot en pause reste en pause.
3. Si le journal signale un objet manquant, restaurez cet objet puis appelez `DurableBatches.resume(node)`.

Consultez la [configuration d’un lot durable](https://github.com/fg1nc/legio/blob/main/legio-batch/README.fr.md#figer-le-code-et-les-entrées) pour les paramètres Java et les conditions de reprise.

### Suivre ses calculs dans la console

Dans `legio-console --ui`, l’onglet **Calculs → Détachés** liste les calculs détachés, les planifiés et les services. Il permet
de les annuler ou de les supprimer. La console suit les mêmes droits que les autres membres : un calcul détaché n’y apparaît que
si `readableBy` ou `controlledBy` contient son identité, affichée sous la liste. Fixez-la avec `LEGIO_NODE_ID` pour la connaître d’avance.

### Pendant une coupure réseau

Seul le côté qui voit **plus de la moitié des membres de données** poursuit les calculs détachés. L’autre les suspend, puis les reprend seul quand les membres se retrouvent.

| Situation | Calculs détachés |
|---|---|
| Coupure 2 contre 3 | Les 3 poursuivent, les 2 suspendent |
| Coupure 1 contre 1, ou 2 contre 2 | Les deux côtés suspendent |
| Un membre sur deux tombe (panne) | Suspendus : le survivant ne distingue pas une panne d’une coupure |
| Un membre sur deux s’arrête proprement | Le survivant continue |
| Pannes successives de 5 à 2 membres, avec le temps de les constater | Continuent |

Prévoyez **trois membres de données** pour qu’une panne ne suspende rien. Les membres *lite* ne comptent pas.

- **Côté suspendu.** L’étape en cours est interrompue et son résultat écarté. Un code qui ignore l’interruption continue, sans effet sur le job. `status` indique `SUSPENDED` et le journal du membre porte une seule ligne. `submitDetached`, `cancel` et `remove` sont refusés avec `JobRefusedException` (`UNAVAILABLE`), sans rien enregistrer : rejouez la demande plus tard ou depuis l’autre côté. Un résultat déjà publié reste lisible.
- **Reprise.** Elle est automatique. L’étape interrompue recommence depuis son début.
- **Membre perdu pour de bon.** Redémarrez-le avec la même identité (`LEGIO_NODE_ID` ou son répertoire d’identité), ou lancez un nouveau membre à la même adresse. Le cluster sait alors que l’ancien processus ne tourne plus. Vérifiez d’abord qu’il est bien arrêté : remplacer un membre seulement isolé peut faire tourner le job des deux côtés.
- **Même identifiant des deux côtés.** Si toutes les copies d’un job se trouvent du côté suspendu, l’autre côté ne le connaît pas et accepte une nouvelle soumission sous le même identifiant. Au retour du réseau, **la soumission la plus récemment acceptée est gardée, l’autre job et son résultat sont perdus**. Pour l’éviter, donnez un identifiant propre à chaque soumission, par exemple avec la date ou un UUID : deux calculs différents ne se remplacent alors jamais. Rejouer la même demande de l’autre côté peut seulement refaire le même calcul.
- **Ce qui n’est pas garanti.** Les premières secondes d’une coupure, avant sa détection, les deux côtés peuvent exécuter la même étape. Un seul résultat est conservé au retour : un succès l’emporte sur un échec, puis la tentative la plus récente. Les effets externes, eux, peuvent avoir eu lieu deux fois. Un membre redémarré alors qu’il est isolé forme un nouveau cluster et accepte des jobs.

La règle précise est dans [ARCHITECTURE.md](../ARCHITECTURE.fr.md#9-calcul-distribué-jalon-4).

### Lancer un Dataset depuis une étape

Une étape peut lancer une action Dataset, y compris avec les classes d’une [application déployée](../reference/compute.fr.md#calcul-distribué).

```java
var definition = JobDefinition.of(ctx -> Datasets.on(ctx.legio())
        .<String, String>fromMap("commandes")
        .count());
```

Utilisez les actions qui attendent leur résultat, comme `count()`. Elles rendent la place d’exécution de l’étape
pendant l’attente. Un `countAsync().join()` la garde et peut bloquer le membre si toutes ses places attendent ainsi.

### Lire le lendemain depuis un autre membre Java

Le membre `suivi` de l’exemple peut appeler `legio.jobs().result("cloture-2026-12-24")`
après le départ du soumetteur. Chaque appel vérifie ses droits. La valeur peut expirer
entre la consultation de `status` et celle de `result`. Traitez alors `JobResultExpiredException`.

`retainResultFor` couvre de 1 ms à 30 jours, en millisecondes entières, avec un défaut de
24 h. Le délai commence à la publication du succès. Gardez les horloges des membres
synchronisées. Dès l’échéance, les lecteurs refusent la valeur et le primaire la retire
de l’inscription lors de son prochain passage. L’identifiant, les droits et l’état final
restent en mémoire jusqu’à `remove(id)`. Prévoyez ce retrait une fois le rejeu inutile, ou laissez le cluster le faire
après une [durée réglée](../reference/compute.fr.md#retirer-les-jobs-terminés).
Changer le délai dans une nouvelle demande sur le même identifiant donne `CONFLICT`.

### Publier une sortie volumineuse

La valeur finale sérialisée est limitée à **256 Kio**, encodage compris. Si le rapport
dépasse cette taille, écrivez les lignes au fil de l’eau dans une map dédiée à ce calcul,
puis renvoyez une `ClusterJobs.MapOutput` avec son nom et le nombre de lignes attendu.
La [démo publication](../../legio-examples/src/main/java/io/fginc/legio/examples/compute/JobPublicationDemo.java)
lance successivement les JVM du soir et du matin avec `./gradlew demo -Pdemo=publication`.

```java
// Dernière étape, après écriture confirmée des 100 lignes
return new ClusterJobs.MapOutput("rapport-42", 100);
```

```java
// Autre JVM autorisée, après publication
var sortie = (ClusterJobs.MapOutput) legio.jobs().result("cloture-42");
String ligne = legio.<Integer, String>memberMap(sortie.name()).get(0);
```

Legio vérifie le nombre de lignes à la publication et à chaque lecture de la référence,
sans réunir les lignes. Une map absente ou incomplète échoue à la publication. En cas
de perte de lignes après publication, `result` lève `LegioException`. Le nombre attendu
doit être positif. Pour une sortie vide, renvoyez directement une valeur vide.

Le comptage ne détecte pas un remplacement à nombre de lignes égal. Choisissez un nom
unique, attendez la confirmation des écritures et gardez la map inchangée pendant les
lectures. Les droits du job protègent la référence. L’application gère séparément
l’accès à la map et son nettoyage, y compris en cas d’annulation. Ni `remove` ni
l’expiration du résultat ne suppriment la map.

## Retrouver un résultat depuis une autre JVM

Par défaut, seul le membre qui lance une action reçoit son résultat. Avec `publishing`, les actions issues de cette vue publient aussi leur résultat dans le cluster. Pour une jointure, construisez ses deux entrées depuis la même vue. Utilisez une action `…Tracked` pour obtenir l’identifiant et le futur typé. Cet exemple autorise la lecture au membre dont le `nodeId` est `lecteur`, et la lecture ainsi que l’annulation à `operations`.

```java
var acces = new io.fginc.legio.dataset.api.DatasetJob.Access(
        java.time.Duration.ofMinutes(5),
        java.util.Set.of("lecteur"),
        java.util.Set.of("operations"));
var calcul = Datasets.on(legio).publishing(acces)
        .<String, String>fromMap("commandes")
        .values()
        .toKeyed(ville -> ville, ville -> 1)
        .reduceByKey(Integer::sum)
        .entries()
        .takeOrderedTracked(10, (a, b) -> {
            int ordre = Integer.compare(b.getValue(), a.getValue());
            return ordre != 0 ? ordre : a.getKey().compareTo(b.getKey());
        });
String id = calcul.id();
System.out.println(id);
var classement = calcul.result().join();
```

Transmettez `id` par votre application. Pour consulter seulement l’état sans charger les classes applicatives, utilisez `Datasets.on(legio).outcomeStatus(id)`. Le membre `lecteur` rejoint le même cluster, avec les mêmes types et sérialiseurs, puis interroge la publication.

```java
var publication = Datasets.on(legio).outcome(id).orElseThrow();
switch (publication.status()) {
    case RUNNING, COMMITTING -> System.out.println("En cours");
    case SUCCEEDED -> System.out.println(publication.result());
    case CANCELLED -> System.out.println("Annulé");
    case FAILED -> System.out.println(publication.error());
    case EXPIRED -> System.out.println("Accès expiré depuis " + publication.expiresAt());
}
```

- **Tentatives et résultat.** `job(id)` suit les étapes de la première tentative. `outcome(id)` inclut les éventuelles reprises après perte du cache, la réduction locale et la validation finale d’une écriture. Si le futur réussit, le résultat publié peut être relu après le départ du membre émetteur tant qu’une copie subsiste. Un départ avant la publication peut laisser une action en attente. Chaque phase en attente est limitée à 24 heures. La reprise après arrêt de tout le cluster reste hors garantie.
- **Annulation.** Le membre émetteur et les contrôleurs peuvent appeler `Datasets.on(legio).cancelJob(id)`. La première transition enregistrée par le primaire décide dans un cluster connecté. La méthode renvoie `true` si l’annulation l’emporte ou a déjà eu lieu. Dès `COMMITTING`, la validation de la sortie a priorité et peut encore échouer. Si la réponse se perd, relisez `outcome(id)`. Les tâches en cours peuvent continuer malgré l’interruption. `externalEffectsPossible()` signale les actions `write`, `foreach`, `saveToMap`, `visitWhile` ou `anyMatch` dont les effets peuvent subsister, même après annulation. Rendez aussi les fonctions utilisateur idempotentes.
- **Droits et conservation.** Les contrôles portent sur l’UUID du membre dans un cluster de confiance. Fixez `nodeId` ou conservez le répertoire d’identité par défaut pour garder les droits après redémarrage. Avec `persistIdentity(false)` sans `nodeId`, l’UUID change à chaque démarrage. Ces contrôles ne cloisonnent ni les utilisateurs d’un même membre ni le code exécuté sur celui-ci. Un membre sans droit reçoit `SecurityException`. Le résultat est accessible de 1 ms à 1 h après la fin, selon `retention`. Il devient ensuite `EXPIRED` sans valeur durant environ une minute avant suppression. Un identifiant inconnu, non publié ou oublié renvoie `Optional.empty()`.
- **Volume.** Au-delà de 256 Kio sérialisés, la publication échoue sans résultat tronqué. Utilisez `saveToMapTracked("classement")` pour une grande sortie. `outputMap()` donne son nom. Vérifiez `SUCCEEDED` avant de lire la map, qui peut contenir des écritures partielles. Les droits et la durée de conservation de la publication ne se propagent pas à cette map.

Depuis la racine du dépôt, essayez ensuite les [démos distribuées](../examples/demos.fr.md).

```bash
./gradlew demo -Pdemo=dataset
./gradlew demo -Pdemo=dataset-jobs
./gradlew demo -Pdemo=stream-windows
./gradlew demo -Pdemo=stream-exactly-once
```

La première soumet un calcul depuis un membre léger. La deuxième suit un job en cours. Les deux dernières montrent le traitement des événements tardifs et la reprise à partir d’un point de contrôle.

Une tâche peut être réexécutée après une panne. Évitez les effets externes non idempotents dans les transformations. Une reprise avec validation unique des sorties dépend du protocole de la destination. La démo utilise une destination transactionnelle. Le [connecteur Kafka](../../legio-stream-kafka/README.fr.md) peut livrer un même message plusieurs fois en sortie.

## Partager les créneaux entre applications

Sur chaque membre de calcul, associez les identifiants stables des membres
qui soumettent les tâches à leurs applications. Deux membres peuvent partager
le même quota. Ici, les deux émetteurs de clôture utilisent ensemble au plus
trois des quatre créneaux de chaque membre de calcul.

```java
import io.fginc.legio.ClusterExecutor;
import io.fginc.legio.LegioConfig;
import io.fginc.legio.compute.protocol.ComputeScheduling;
import java.util.Map;

var policy = new ComputeScheduling(
        Map.of("cloture-1", "cloture", "cloture-2", "cloture", "sim-1", "simulation"),
        Map.of("cloture", new ComputeScheduling.Limit(2, 3),
               "simulation", new ComputeScheduling.Limit(0, 4)),
        2);
var config = LegioConfig.builder()
        .service(ClusterExecutor.SERVICE)
        .taskConcurrency(4)
        .option(ComputeScheduling.POLICY, policy)
        .build();
```

Sur chaque membre autonome `legio-server`, ces réglages donnent le même résultat.

```sh
export LEGIO_TASK_CONCURRENCY=4
export LEGIO_COMPUTE_POLICY='2;cloture:2:3:cloture-1,cloture-2;simulation:0:4:sim-1'
```

Le premier entier positif fixe le nombre d’admissions par point de priorité gagné.
Chaque groupe décrit ensuite une application, sa priorité entière, son nombre
positif de créneaux et les identifiants des membres émetteurs séparés par des
virgules. Un point-virgule sépare les groupes. Chaque application et chaque
identifiant ne doivent apparaître qu’une fois. On peut aussi utiliser
`--compute-policy` ou `LEGIO_COMPUTE_POLICY_FILE`.

La priorité la plus élevée passe en premier parmi les applications qui
disposent encore de quota. Les tâches en cours continuent. Dans cet exemple,
une application en attente gagne un point toutes les deux admissions.
À priorité égale, celle qui attend depuis le plus longtemps passe en premier.
Après chaque admission, son bonus repart à zéro. Les jobs d’une même
application passent à tour de rôle. Les quotas sont des plafonds locaux,
sans réservation de capacité.

Les membres sans affectation partagent la priorité zéro et la limite globale
du membre de calcul. Sans politique, la rotation entre jobs reste inchangée.
Les appels locaux utilisent l’identité du membre local.
Deux applications soumises depuis le même membre partagent donc la même règle,
même si elles utilisent des archives Java distinctes.

Une sous-tâche soumise depuis le fil qui exécute la tâche compte pour le membre
qui a soumis la première tâche, quel que soit le membre qui la lance. C’est aussi
le cas des lots, des agrégations et des datasets lancés depuis ce fil. Un job
détaché compte pour le membre qui l’a soumis. Un job nommé, planifié ou de service
compte pour le membre qui l’exécute.

Le quota suit le fil de la tâche. Une sous-tâche soumise depuis
`CompletableFuture.supplyAsync(...)`, depuis un pool de la tâche ou depuis un fil
qu’elle démarre compte pour le membre qui exécute la tâche : le plafond de
l’application du soumetteur ne s’applique plus. Pour garder le soumetteur, lisez
`PaidCompute.payer()` sur le fil de la tâche, avant de changer de fil, puis
passez-le à `PaidCompute.submit(...)`.

```java
import io.fginc.legio.Mandatum;
import io.fginc.legio.MemberContext;
import io.fginc.legio.compute.protocol.PaidCompute;
import io.fginc.legio.engine.Compute;
import java.util.concurrent.CompletableFuture;

Mandatum<String> tache = ctx -> {
    var membre = MemberContext.of(ctx.legio());
    var calcul = membre.engine(PaidCompute.class);
    String payeur = calcul.payer(); // sur le fil de la tâche
    Mandatum<String> sousTache = sous -> sous.member().uuid();
    var envoi = CompletableFuture.supplyAsync(() -> calcul.submit(
                    ctx.member(),
                    MemberContext.encodeTask(sousTache),
                    new Compute.Context(membre.newId(), "CALL", -1, 0),
                    payeur))
            .thenCompose(reponse -> reponse);
    return (String) membre.serializer().fromBytes(calcul.await(envoi));
};
```

`calcul.await(...)` rend le créneau de la tâche pendant l’attente, comme `get()`.
Un membre qui n’annonce pas `compute.payer@1` compte la
sous-tâche pour le membre qui la lui envoie.

Les quotas répartissent les créneaux entre des applications qui se font
confiance. Ils ne forment pas une barrière entre elles : un membre choisit son
identifiant et peut déclarer n’importe quel soumetteur, donc puiser dans le quota
d’une autre application.

Une tâche qui attend une sous-tâche avec `get()` ou `join()` rend son créneau, puis
en reprend un dans le même quota. L’attente peut donc dépasser le délai donné à
`get`. Attendez chaque future séparément : `CompletableFuture.allOf(...).join()` garde
le créneau, et la tâche attend sans fin si ses sous-tâches en ont besoin.

Avant d’envoyer un paquet, un [lot adaptatif](../../legio-batch/README.fr.md#distribution-adaptative)
vérifie qu’un créneau est libre et que le quota de son application n’est pas atteint.
Sinon, il s’adresse à un autre membre.

[Calcul distribué](../reference/compute.fr.md#calcul-distribué) · [Datasets](../reference/datasets.fr.md#datasets) · [Streaming](../reference/streaming.fr.md#streaming) · [Suite — persistance](persistence.fr.md)
