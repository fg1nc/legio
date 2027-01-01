<!-- À garder synchronisé avec README.md. -->

# Legio API · Java 17

[English](README.md)

`io.fginc.legio:legio-api` contient le contrat applicatif. Il ne dépend que du JDK.
Pour les maps, le module métier peut se limiter à cette dépendance.
Pour les vues Dataset, Streaming et Fichiers, ajoutez [legio-operations-api](../legio-operations-api/README.fr.md).
Nuntius et les moteurs concernés apportent ces contrats portables.

```java
import io.fginc.legio.api.Legio;

class Capitales {
    static String enregistrer(Legio legio, String pays, String ville) {
        return legio.map("capitales").put(pays, ville);
    }
}
```

| Initialisation | Dépendance directe | Java |
| --- | --- | --- |
| [`Nuntius.connect(uri, token)`](../legio-nuntius/README.fr.md) | `io.fginc.legio:legio-nuntius` | 17+ |
| [`LegioNode.start(config)`](../legio-core/README.fr.md) | `io.fginc.legio:legio` | 25+ |

Utilisez la même version pour les trois artefacts. La fermeture d’un client
arrête ses échanges HTTP. La fermeture d’un membre le fait quitter le cluster.

## Rendus de commandes

Les trois classes `ComputeLines`, `MapLines` et `ServiceLines` se trouvent dans
`io.fginc.legio.operations` de [legio-operations-api](../legio-operations-api/README.fr.md).
Les applications qui les appellent directement doivent inclure [legio-render](../legio-render/README.fr.md)
à l’exécution (Java 21 minimum pour ce module). La CLI et les rapports le font déjà. Aucune dépendance supplémentaire
pour le contrat applicatif `Legio`.

## Maps de chaînes

`map(nom)` donne une `io.fginc.legio.api.LegioMap<String, String>` avec `name`, `get`,
`containsKey`, `put` avec ou sans `Duration`, et `remove`. Une écriture ou une
suppression renvoie la valeur précédente, y compris si elle est vide. Une absence
donne `null`. Les [limites HTTP](../clients/README.fr.md) s’appliquent en accès distant.

## Maps typées

```java
import io.fginc.legio.api.Codec;
import io.fginc.legio.api.Consistency;
import io.fginc.legio.api.Legio;
import java.util.Map;

class Stock {
    static boolean réserver(Legio client) {
        var stock = client.map("stock", Codec.INTEGER, Codec.LONG, Consistency.AVAILABLE);
        stock.putIfAbsent(42, 10L);
        return stock.replace(42, 10L, 9L);
    }

    static void parcourir(Legio client) {
        var stock = client.map("stock", Codec.INTEGER, Codec.LONG);
        stock.putAll(Map.of(12, 4L, 13, 8L));
        String curseur = null;
        do {
            var page = stock.page(curseur, 32);
            page.items().forEach(System.out::println);
            curseur = page.next();
        } while (curseur != null);
    }
}
```

Les codecs s’exécutent chez l’appelant. Les clés et les valeurs restent des chaînes dans le moteur.
`Codec.TEXT` préserve le texte, `INTEGER` et `LONG` utilisent les formats décimaux signés
sur 32 et 64 bits, `UUID_TEXT` la forme canonique minuscule avec tirets. Un client Python
peut ainsi lire la clé `42`, représentée par `"42"` pour les clients texte.

Pour un type métier, `Codec.of(encodeur, décodeur)` attend deux conversions inverses.
Une clé doit toujours produire le même texte et deux clés distinctes doivent rester distinctes.
Utilisez les mêmes codecs sur toute la map. Une valeur texte incompatible peut provoquer
une erreur de décodage de la valeur précédente après une écriture réussie.

- `putIfAbsent(k,v,durée)` insère avec une durée de vie dans la même opération atomique. Une valeur
  présente garde la sienne. C’est une [opération facultative](../docs/reference/maps.fr.md#capacités-dun-serveur).
- `put(k,v,durée,inactivité)` et `putIfAbsent(k,v,durée,inactivité)` fixent les deux limites de l’entrée, zéro
  désactivant l’une ou l’autre. `setTtl(k,durée)` change la durée de vie sans envoyer la valeur et renvoie `false` si
  l’entrée est absente ou expirée. Ces opérations sont facultatives aussi. Voir les
  [limites d’une entrée](../docs/reference/maps.fr.md#limites-dune-entrée).
- `putIfAbsent(k,v)`, `replace(k,v)`, `replace(k,attendu,v)` et `remove(k,attendu)` renvoient
  un booléen. La comparaison et la mutation forment une seule opération sur le primaire.
- `getAll` et `removeAll` renvoient les entrées présentes. `putAll` écrit les associations.
  Un lot de 64 entrées au plus utilise une requête HTTP. Chaque clé est traitée atomiquement.
  En cas d’erreur, une partie du lot peut déjà être appliquée. Vérifiez les clés avant de réessayer.
- `removeAll(predicate)` et `executeOnEntries(processor, predicate)` agissent sur les entrées qui vérifient un
  `MapPredicate`, trouvées par les membres, et renvoient leur nombre. Elles sont facultatives et réservées à
  l’opérateur en HTTP. Voir [les garanties et les limites](../docs/reference/maps.fr.md#entrées-qui-vérifient-un-prédicat).
- `page(curseur, limite)` lit de 1 à 64 entrées au maximum, dans l’ordre du moteur.
  Un curseur est opaque, propre à la map et réutilisable sur un autre membre du cluster.
  Le contenu peut évoluer entre deux pages. `next() == null` indique la fin.
- `getAsync`, `putAsync`, `setAsync`, `removeAsync`, `deleteAsync` et `putAllAsync` rendent un `CompletableFuture`, sans
  retenir de thread pendant l’attente du réseau. 1 024 opérations au plus sont en cours par membre ou client. Voir
  [les règles, l’annulation et un exemple](../docs/reference/maps.fr.md#opérations-asynchrones).
- `addEntryListener` écoute la map, une clé ou les entrées d’un `MapPredicate`, filtrées par les membres
  qui les détiennent. C’est une opération facultative. Voir
  [les règles et les pertes](../docs/reference/maps.fr.md#une-clé-ou-un-prédicat).
  Une [map répliquée](../docs/reference/maps.fr.md#écouter-une-map-répliquée) a les mêmes méthodes. Une file et un ensemble ont
  [`addItemListener`](../docs/reference/services.fr.md#écouter-une-file-ou-un-ensemble).
- `follow(prédicat, suiveur)` donne les entrées qui vérifient un `MapPredicate`, puis chacun de leurs changements. C’est une
  opération facultative. Pour lire le résultat comme une map locale, prenez `QueryCache`. Voir
  [la vue locale par requête](../docs/reference/maps.fr.md#vue-locale-par-requête).
- `evict(k)` et `evictAll()` retirent des entrées de la mémoire sans toucher à la base placée derrière la map.
  `putTransient(k,v)` écrit une valeur que cette base ne voit pas, `flush()` y fait écrire ce qui attend et
  `loadAll(clés, remplacer)` y relit 64 clés au plus. Ces opérations sont facultatives. Voir
  [leurs garanties](../docs/reference/maps.fr.md#agir-sur-la-mémoire-ou-sur-le-stockage-seulement).
- `Consistency.ONE`, `QUORUM`, `ALL` et `AVAILABLE` concernent les opérations sur clé
  et les lots. `size`, `clear` et `page` gardent leur portée globale. Le serveur réserve `clear` à l’opérateur.
- `replicatedMap("tarifs", Codec.INTEGER, Codec.LONG)` renvoie une `LegioEntries`
  sur la copie du membre contacté. Elle propose `name`, `get`, `put`, `remove`, `containsKey`,
  `size`, `clear` et `addEntryListener`. Les modifications se propagent de façon asynchrone, y compris vers les membres lite.

Sur un membre, `map(...)` renvoie une `MemberMap` : le même contrat, plus les clés et les écouteurs
locaux. La page [Maps](../docs/reference/maps.fr.md#le-même-code-sur-un-membre-et-sur-un-client) donne les
opérations disponibles par mode et la migration depuis `memberMap`.

Pour utiliser les vues de `ConcurrentMap` ou exécuter des traitements embarqués,
appelez `node.memberMap(nom)` sur un [`LegioNode`](../legio-core/README.fr.md).
Pour une map répliquée en entier sur chaque membre, utilisez `node.memberReplicatedMap(nom)`.
Les types `Consistency`, `MapPage`, `LegioException` et `UnknownOutcomeException`
s’importent depuis `io.fginc.legio.api`.

## Calcul et coordination

Le même code s’exécute avec un `Legio` obtenu depuis un membre complet, un membre
lite ou Nuntius. Le cluster traite les données. Le client reçoit les lignes projetées
et le curseur de la page suivante.

```java
import io.fginc.legio.api.Compute;
import io.fginc.legio.api.Legio;
import java.time.Duration;
import java.util.List;

class Villes {
    static void afficher(Legio client) throws Exception {
        var villes = new Compute.Query("cities", "this = 'Paris'", List.of("__key"), null, null, null);
        String curseur = null;
        do {
            var page = client.compute().query(villes, curseur, 64);
            for (var ligne : page.rows()) System.out.println(ligne.values().getFirst().value());
            curseur = page.next();
        } while (curseur != null);
    }

    static void reserver(Legio client) throws Exception {
        try (var session = client.openSession(Duration.ofSeconds(30))) {
            long jeton = session.tryLock("import", Duration.ofSeconds(2));
            if (jeton == 0) return;
            try {
                // La ressource protégée doit refuser tout jeton inférieur au dernier accepté.
                System.out.println(jeton);
            } finally {
                session.unlock("import");
            }
        }
    }
}
```

- `Query` accepte `*` ou jusqu’à 32 comparaisons reliées par `and` et `or`.
  La projection par défaut renvoie `__key` et `this`. Un agrégat utilise une projection
  vide, une opération (`COUNT`, `MIN`, `MAX`, `SUM`, `AVG`), un champ sauf pour `COUNT`
  et éventuellement un champ de regroupement. Tous les groupes arrivent en une seule réponse.
  La valeur d’une cellule est une chaîne ou `null`, son type est indiqué séparément.
- `executeOnKey`, `executeOnKeys` et `executeOnEntries` appliquent `SET`, `APPEND` ou
  `REMOVE` aux entrées texte et renvoient les valeurs précédentes. L’atomicité est par clé.
  Une opération sur toutes les entrées renvoie tous ses résultats en mémoire.
- `execute`, `submit`, `schedule` et `service` prennent une référence `Task(application, className)`.
  L’opérateur déploie au préalable une classe `Mandatum` de confiance avec un constructeur public
  sans argument. `cancel` demande une interruption coopérative et conserve l’identifiant.
  Les effets externes déjà produits peuvent subsister.
- `schedule` prend une expression cron ou un `Schedule` : une fois après un délai, à fréquence fixe, ou avec un délai
  après chaque fin. `runs(id)` relit les dix dernières exécutions. Voir les
  [garanties et la comparaison des modes](../docs/reference/compute.fr.md#tâches-différées-et-périodiques).
- Sur `BatchOperations.on(legio)`, `count` et `startDataset` comptent les valeurs d’une map, avec `DISTINCT` pour dédupliquer.
  Conserver l’identifiant de `startDataset` pour `outcome` et `cancelDataset`. Le membre de
  soumission conserve l’aperçu pendant cinq minutes après la fin du calcul.
- Sur `StreamingOperations.on(legio)`, `startStream` relie deux topics texte distincts et filtre par préfixe. Utiliser
  `stream` et `cancelStream` avec l’identifiant retourné. Les fonctions Java libres et
  les graphes de calcul personnalisés restent sur les membres.

### Référence atomique

`legio.atomicReference(nom, codec)` renvoie une `LegioReference<T>`, une valeur unique tenue par les membres CP,
avec `get`, `set`, `getAndSet` et `compareAndSet`. Elle vaut `null` avant la première écriture. La comparaison
porte sur le texte encodé, donc le codec doit être déterministe et commun à tous. La valeur encodée tient en
64 Kio (`LegioReference.MAX_BYTES`). C’est une
[opération facultative](../docs/reference/maps.fr.md#capacités-dun-serveur). Les garanties en cas d’échec sont
dans la [référence](../docs/reference/cluster.fr.md#références-atomiques).

### Compte à rebours

`legio.countDownLatch(nom)` renvoie un `LegioCountDownLatch`, un nombre tenu par les membres CP, avec `trySetCount`,
`countDown`, `getCount` et `await`. Il vaut zéro tant que `trySetCount` ne l’a pas fixé. À zéro, il libère tous ceux qui
attendent, puis peut resservir pour un autre tour. L’attente va de 0 à 300 secondes. C’est une
[opération facultative](../docs/reference/maps.fr.md#capacités-dun-serveur). Les garanties en cas d’échec sont
dans la [référence](../docs/reference/cluster.fr.md#comptes-à-rebours).

### Calcul détaché

Déployer la classe sur le cluster et configurer des identifiants de membres stables.
Le membre qui accepte la demande peut relire et contrôler le calcul. Un membre de
données doit disposer d’une copie de secours et d’un autre membre de données. Le reçu
confirme la prise en charge par le cluster. Le client peut alors se fermer.

```java
var calcul = client.compute();
var recu = calcul.submitDetached("cloture-42", new Compute.Task("finance-v1", "finance.Total"),
        List.of("matin"), List.of("exploitation"), Duration.ofHours(6));
System.out.println(recu.id() + " " + recu.acceptedAt());
```

Depuis le membre `matin` ou une connexion Nuntius vers ce membre, consulter
`compute().job("cloture-42")`. Après `SUCCEEDED`, `compute().result("cloture-42")`
renvoie un `JobResult`. Lire `value()` pour un scalaire converti en texte, éventuellement
nul. Pour un résultat volumineux, `outputMap()` et `entries()` décrivent une map
vérifiée dont les lignes restent sur le cluster. Le lecteur a besoin des droits
sur cette map pour y accéder. L’API distante accepte une référence à une tâche
déployée. Un plan Java libre se construit sur un membre.

- Les droits portent sur les identifiants des membres. Le premier groupe peut suivre
  et lire le résultat, le second peut aussi annuler et supprimer. Le client HTTP doit
  en outre disposer du jeton opérateur pour soumettre, récupérer, annuler ou retirer.
- Donner un identifiant propre à chaque soumission. Pendant une coupure réseau, un identifiant réutilisé peut
  [remplacer un autre job](../docs/guides/compute.fr.md#pendant-une-coupure-réseau).
- En cas de perte du reçu ou de `UnknownOutcomeException`, renvoyer **le même identifiant,
  la même tâche, les mêmes droits et la même durée**. Un rejeu renvoie le reçu d’origine
  avec `created() == false`. Un autre contenu pour cet identifiant est refusé. La
  déduplication concerne la soumission. Une étape peut être rejouée après une panne
  du membre qui l’exécute. Prévoir des effets externes idempotents.
- Le résultat est conservé pendant 24 h par défaut après le succès. La durée doit
  être un nombre entier de millisecondes compris entre 1 ms et 30 jours. L’état
  `EXPIRED` conserve l’identifiant. Une relecture du résultat via HTTP renvoie 410
  même si le dernier état consulté était `SUCCEEDED`.
- Pendant une coupure réseau, le côté sans majorité répond `SUSPENDED` avec la raison dans `error`. Il refuse
  `submitDetached`, `cancel` et `removeJob` (503 via HTTP). Le calcul [reprend au retour](../docs/guides/compute.fr.md#pendant-une-coupure-réseau).
- `cancel(id)` garde l’état `CANCELLED` si l’annulation l’emporte.
  `removeJob(id)` libère explicitement l’identifiant et permet une nouvelle exécution.
  Utiliser aussi `removeJob` pour retirer un service ou une tâche périodique.

### Sessions CP

Activer au moins trois membres CP. Une session représente un propriétaire logique, même
entre plusieurs threads. Ouvrir une session par concurrent. Les verrous sont réentrants.
Une opération renouvelle le bail de 1 à 300 secondes. Appeler `renew()` pendant une période
inactive et choisir une attente strictement inférieure au bail. La fermeture ou la perte de
session libère les verrous et les permis dès que le groupe Raft le permet. Après
`Coordination.Lost`, abandonner les jetons détenus et ouvrir une autre session.
Un délai réseau dépassé laisse l’issue d’une écriture incertaine. Éviter les répétitions automatiques.

`initSemaphore` fixe les permis d’un sémaphore une fois. `increasePermits` et `reducePermits` les changent ensuite,
`drainPermits` prend tous ceux qui sont libres. Ce sont des
[opérations facultatives](../docs/reference/services.fr.md#capacités-et-erreurs). La
[référence](../docs/reference/cluster.fr.md#permis-des-sémaphores) donne leurs bornes et leurs effets.

```java
session.initSemaphore("connexions", 10);
if (session.tryAcquire("connexions", Duration.ofSeconds(2))) {
    try { interroger(); } finally { session.release("connexions"); }
}
session.reducePermits("connexions", 6); // au plus 4 à la fois
```

`transact` vérifie ensemble les anciennes valeurs de 1 à 64 clés distinctes de maps CP
avant de les modifier. Dans `Coordination.Update`, `null` en valeur attendue signifie
une clé absente et `null` en nouvelle valeur demande une suppression.
`session.map(nom, codecClé, codecValeur)` donne une vue typée d’une map CP. Sa méthode `update`
prépare une étape de `transact` :

```java
static boolean virer(Coordination session, int de, int vers, long montant) throws Exception {
    var comptes = session.map("comptes", Codec.INTEGER, Codec.LONG);
    Long source = comptes.get(de);
    Long cible = comptes.get(vers);
    if (source == null || cible == null || source < montant) return false;
    return session.transact(List.of(
            comptes.update(de, source, source - montant),
            comptes.update(vers, cible, cible + montant)));
}
```

`putIfAbsent` écrit une clé absente en une étape atomique : `null` signifie que cet appel l’a créée, sinon la réponse
est la valeur présente. `set` et `delete` écrivent sans lire ni renvoyer l’ancienne valeur. Ce sont des
[opérations facultatives](../docs/reference/services.fr.md#capacités-et-erreurs), aussi présentes sur la session
(`mapPutIfAbsent`, `mapSet`, `mapDelete`). La [référence](../docs/reference/cluster.fr.md#maps-cp-et-transactions) décrit
les réponses perdues.

```java
var reglages = session.map("reglages", Codec.TEXT, Codec.INTEGER);
Integer present = reglages.putIfAbsent("jour-de-cloture", 5);
int jour = present == null ? 5 : present; // le même pour tous
```

## Services

Une application qui reçoit un `Legio` peut utiliser les mêmes opérations sur un membre complet,
un membre lite ou [Nuntius](../legio-nuntius/README.fr.md#structures-distribuées).
Les structures portables contiennent des chaînes UTF-8. Avec un [codec](#maps-typées) en dernier argument,
`queue`, `crdtSet` et `topic` rendent une `LegioQueue`, un `LegioSet` ou un `LegioTopic` du type voulu.
Les compteurs et ensembles CRDT lisent la copie locale du membre contacté, avec propagation asynchrone.

| Vue | Opérations |
| --- | --- |
| `counter(name)` | `get`, `addAndGet`, `getAndAdd` et leurs variantes, `session` ([lire ses propres écritures](../docs/reference/services.fr.md#compteurs-et-sessions)) |
| `crdtSet(name)` | `add`, `remove`, `contains`, `size`, `values` triées |
| `multiMap(name)` | `add`, `values`, `count`, `remove`, `removeAll`, avec des codecs facultatifs. Voir [MultiMap](../docs/reference/multimap.fr.md) |
| `queue(nom, capacité)` | `size`, `peek`, `offer` et `poll` immédiats ou avec une `Duration` |
| `topic(nom, capacité)` | `publish`, `publishAll`, `publishAsync`, `publishAllAsync`, `subscribe` et `addMessageListener` avec curseur facultatif |
| `ringBuffer(nom, capacité)` | `add`, `read` et `readOne` immédiats ou avec une `Duration`, `bounds`. Voir [RingBuffer](../docs/reference/ring-buffer.fr.md) |
| `list(name)` | `add` à la fin ou à un indice, `get`, `set`, `remove`, `size`, `page`, avec un codec facultatif. Voir [List](../docs/reference/list.fr.md) |
| `objects()` | `list`, `statistics` et `destroy` pour les objets de tout type. Voir [Objets distribués](../docs/reference/objects.fr.md) |
| `watch(map, clé)` | Flux de changements, toutes les clés si la clé vaut `null` |
| `FileAccess.on(legio).files(tree)` | `list`, `directory`, `stat`, `preview`, `createDirectories`, `move`, `delete`, `upload`, `download` |
| `observe()` | `info`, `clusterInfo`, `jvmInfo`, `persistence`, `maintenanceStatus`, `mapNames`, `maps`, `page`, `stats`, `route`, `indexes` |
| `admin()` | Déploiement d’un JAR de confiance, état, attributs, index, chargement, sauvegarde, restauration, acceptation des pertes et maintenance |

`nextId()` crée un identifiant. `FileAccess.on(legio).fileTrees()` liste les arbres. Les chemins locaux de transfert
sont ouverts par le processus appelant. Fermez chaque flux avec un bloc try-with-resources.
Pour l’accès embarqué aux structures Java génériques, utilisez `memberSet`,
`memberQueue` et `memberTopic` sur `LegioNode`. La page
[Collections et services](../docs/reference/services.fr.md) donne les opérations disponibles par mode, les attentes,
les erreurs et le comportement après une déconnexion.

### Inspection des maps

`map(nom).page(curseur, limite)` renvoie les entrées décodées par les codecs de l’application.
Pour une console, `observe().page(...)` filtre les descriptions des clés avant le décalage
et renvoie jusqu’à 500 lignes. La pagination par décalage relit les lignes sautées.
Sur une map partitionnée, le tri porte sur la page lue. Un total `matched()` à `null`
signale un filtrage interrompu avant la fin. Le mode `KEYS` omet les valeurs.

```java
static void villes(Legio client) throws Exception {
    var vue = client.observe();
    for (var map : vue.maps().maps()) {
        System.out.println(map.name() + " " + map.health().entries());
    }
    var page = vue.page("cities", io.fginc.legio.api.Observation.MapKind.PARTITIONED,
            io.fginc.legio.api.Observation.Columns.ENTRIES, "fr", 0, 20);
    for (var ligne : page.rows()) System.out.println(ligne.key() + " " + ligne.value());
}
```

Le serveur applique les droits de lecture avant de collecter les compteurs.
`mapNames()` suffit pour compléter un nom sans lire les statistiques.

### Observation et maintenance

```java
static void examiner(Legio client) throws Exception {
    var observation = client.observe();
    var instantane = observation.clusterInfo();
    if (!instantane.complete()) System.err.println("Vue partielle");
    var cible = instantane.local();
    System.out.println(observation.jvmInfo(cible).javaVersion());
    System.out.println(client.admin().previewMaintenance(cible).reason());
}
```

`info()` fournit la vue locale. `clusterInfo()` interroge les membres, les mesures de stockage
indisponibles valent `null`. La cible associe UUID et génération du processus. Pour la maintenance,
connectez-vous directement au membre concerné avec une identité autorisée. Un redémarrage invalide
la cible. La prévisualisation ne réserve aucune ressource. L’arrêt exige une maintenance validée.
Le serveur applique les droits à chaque requête. La restauration par nom exige par défaut des
maps persistantes. Seul le mode explicite `ALLOW_VOLATILE_MAPS` autorise une restauration en mémoire.
