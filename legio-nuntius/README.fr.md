<!-- À garder synchronisé avec README.md. -->

# Nuntius · Client HTTP Java 17

[English](README.md)

Le client autonome fonctionne dès Java 17. Le même JAR utilise les threads virtuels à partir de Java 21.
Sous Java 17, chaque abonnement actif utilise deux threads classiques en arrière-plan pour la lecture et la
surveillance du flux. Utilisez `try-with-resources` pour fermer le client et ses abonnements.
Les intégrations Spring Boot et Quarkus demandent toujours Java 21. Le serveur et les membres embarqués
restent en Java 25.

Une application distante utilise une seule dépendance directe. Gradle et Maven récupèrent
[`legio-api`](../legio-api/README.fr.md) et [`legio-operations-api`](../legio-operations-api/README.fr.md) avec le client. Le reste vient du JDK, dont `java.net.http`.
Le client ne lance aucun membre, ne découvre aucun pair et n’ouvre aucun port d’écoute.

```kotlin
dependencies { implementation("io.fginc.legio:legio-nuntius:$legioVersion") }
```

Utilisez la même version pour le serveur et le client. Avec une application modulaire,
déclarez `requires io.fginc.legio.nuntius;`. Le module expose les contrats `io.fginc.legio.api` et `io.fginc.legio.operations` transitivement.

```java
import io.fginc.legio.api.Legio;
import io.fginc.legio.nuntius.Nuntius;
import java.net.URI;
import java.time.Duration;

class Exemple {
    public static void main(String[] args) {
        URI uri = URI.create("http://127.0.0.1:8080");
        try (Legio client = Nuntius.connect(uri, System.getenv("LEGIO_HTTP_TOKEN"))) {
            var villes = client.map("cities");
            String ancienne = villes.put("FR", "Paris", Duration.ofMinutes(5));
            System.out.println(villes.get("FR"));
            System.out.println(villes.remove("FR"));
        }
    }
}
```

Sur une map texte, `put` et `remove(clé)` renvoient la valeur précédente exacte, ou `null` si la clé était absente.
`Duration.ZERO` désactive l’expiration. Omettre la durée applique celle de la map.
La chaîne vide est une valeur. Une entrée d’un autre type provoque une `ClassCastException`
et reste intacte. Utilisez HTTPS hors de la boucle locale.

En cas d’erreur HTTP sur une opération de map, `LegioException` conserve
`HttpStatusException` comme cause. Son `statusCode()` distingue notamment les statuts 401 et 403.
Une écriture peut-être appliquée, par exemple quand sa réponse se perd, provoque `UnknownOutcomeException` :
relisez la clé avant toute nouvelle tentative. Une autre `LegioException` signale une écriture refusée, que vous
pouvez refaire. Fermer le client libère ses ressources.

Les [maps typées](../legio-api/README.fr.md#maps-typées) utilisent les mêmes codecs
que le membre. Pour un seuil explicite, passez une constante de
`io.fginc.legio.api.Consistency` à `map`. Ces méthodes de map signalent les erreurs
réseau via `LegioException`. Les documents détaillés du serveur sont accessibles par `Nuntius.reports()`.
Le [client Python](../clients/python/README.fr.md) et les [exemples HTTP](../clients/README.fr.md)
utilisent le même protocole.

| Méthode | Route du serveur | Remarques |
|---|---|---|
| `observe().mapNames()` | `GET /api/maps?format=names` | noms lisibles parmi les maps connues du cluster, hors maps système et noms contenant des caractères de contrôle. Liste vide sur un serveur sans ce format |
| `map(name).put(clé, valeur)` | `PUT /v1/maps/<map>/entries/<clé>` | 201 à la création, 200 avec la valeur précédente au remplacement |
| `map(name).get(key)` | `GET /v1/maps/<map>/entries/<clé>` | `null` pour une entrée absente |
| `map(name).remove(key)` | `DELETE /v1/maps/<map>/entries/<clé>` | valeur supprimée ou `null` |
| `observe().maps()`, `observe().stats(nom)` | `GET /api/maps?details=stats&format=fields`, `/map-ops/<map>/stats?format=fields` | catalogue filtré par droits et statistiques typées |
| `map(nom, niveau)` | `/v1/maps` et `/map-ops` | vue avec niveau `null` (défaut), `ONE`, `QUORUM`, `ALL` ou `AVAILABLE` pour les opérations sur clé et les lots |
| `replicatedMap(name)` | `/replicated` | vue locale sur le serveur interrogé |
| `observe().clusterInfo()` | `GET /cluster/observe/cluster` | état typé du cluster |
| `admin().deploy(id, jar)` | `POST /compute/deploy?format=fields&id=…` | opérateur authentifié, renvoie `false` si déjà déployé |

## Maps, administration et rapports

Les méthodes `map` et `replicatedMap` renvoient les interfaces de `legio-api`,
`LegioMap` et `LegioEntries`. Utilisez ces types ou `var` pour vos déclarations.
Les vues partitionnées et répliquées offrent `containsKey`, `size` et `clear` (opérateur).
Les vues partitionnées proposent aussi `putIfAbsent`, `setTtl`, `replace` et `page(curseur, limite)`,
ainsi que `removeAll` et `executeOnEntries` avec un prédicat (opérateur).
Devant une base de données, elles ont `evict`, `putTransient` et `loadAll(clés, remplacer)`, ainsi que
`evictAll` et `flush` (opérateur). `flush` et `evictAll` attendent par défaut la réponse du serveur une heure au plus. Voir
[leurs garanties](../docs/reference/maps.fr.md#agir-sur-la-mémoire-ou-sur-le-stockage-seulement).
`getAsync`, `putAsync`, `setAsync`, `removeAsync`, `deleteAsync` et `putAllAsync` envoient au plus 64 requêtes à la
fois et en acceptent 1 024. Voir [les opérations asynchrones](../docs/reference/maps.fr.md#opérations-asynchrones).
Pour la pagination filtrée avec décalage, voir [l’inspection des maps](../legio-api/README.fr.md#inspection-des-maps).

Utilisez `observe().info()` pour lire l’état du membre et `observe().persistence()` pour
suivre la reprise. Pour créer une sauvegarde avec un nom horodaté, appelez
`admin().backupMaps(null)`. La restauration avec `admin().restoreMaps(nom)` exige par
défaut des maps persistantes. Pour changer l’état du cluster ou un attribut, utilisez
`admin().setClusterState(...)` ou `admin().setAttribute(...)`.

Pour afficher un rapport complet, gardez une référence de type `Nuntius` et importez
`io.fginc.legio.operations.OperatorReports.Format`. Appelez `reports().info(Format.JSON)` pour le JSON
ou `reports().info(Format.TEXT)` pour le texte. Les autres rapports sont `cluster`,
`attribute`, `persistence`, `maintenance`, `restart`, `datasets` et `outcome`.
`reports().datasets(id, Format.TEXT)` fournit `body()` et `running()` dans une seule réponse.

Pour lancer un [workflow décrit en YAML](../docs/guides/workflow-files.fr.md), `Nuntius.workflows()` propose `check`,
`submit` et `status`. `submit(Files.readString(fichier), Map.of("day", "2026-12-31"), Format.JSON)` rend le reçu.

## Calcul distant et sessions CP

Utilisez [les plans et exemples de Legio](../legio-api/README.fr.md#calcul-et-coordination)
avec `client.compute()` et `client.openSession(Duration.ofSeconds(30))`. Conservez
la même adresse pendant une session CP. Si le serveur redémarre ou que le bail expire,
`Coordination.Lost` indique qu’il faut abandonner les jetons de verrouillage.
La fermeture du client ferme aussi ses sessions.

Le propriétaire d’un verrou est la session, pas le thread : gardez le jeton rendu par `tryLock`. Les méthodes `getFence`,
`getLockCount`, `isLockedByCurrentThread` et `lockInterruptibly` restent sur les
[membres](../docs/reference/cluster.fr.md#possession-et-interruption-dun-verrou). Après un `tryLock` interrompu, fermez la
session : le serveur a pu prendre le verrou pour elle.

Une session donne accès aux [compteurs atomiques](../docs/reference/cluster.fr.md#compteurs-atomiques)
par `get`, `set`, `addAndGet`, `getAndAdd` et `compareAndSet`. `getAndSet`, les fonctions (`alter`) et
les variantes asynchrones ne sont accessibles que depuis un membre. Un changement qui échoue par une
`IOException`, une `HttpStatusException` 503 ou `Coordination.Lost` a pu être appliqué : relisez la
valeur avant de recommencer.

Elle change aussi les [permis d’un sémaphore](../docs/reference/cluster.fr.md#permis-des-sémaphores) par `drainPermits`,
`increasePermits` et `reducePermits`. Un serveur sans la capacité `cp-semaphore-permits/1` fait lever
`UnsupportedCapabilityException`, et rien ne change. Un changement hors bornes donne une `HttpStatusException` 409.
Après une réponse perdue, relisez `availablePermits`, ou fermez la session s’il s’agissait de `drainPermits`.

Elle écrit aussi dans les [maps CP](../docs/reference/cluster.fr.md#maps-cp-et-transactions) sans les lire d’abord, par
`putIfAbsent`, `set` et `delete` sur `session.map(…)`. Un serveur sans la capacité `cp-map-writes/1` fait lever
`UnsupportedCapabilityException`, et rien ne change. Après une réponse perdue, relisez la clé : un second `putIfAbsent`
peut trouver la valeur du premier.

### Référence atomique

`client.atomicReference(nom, codec)` donne la même [référence atomique](../docs/reference/cluster.fr.md#références-atomiques)
que sur un membre, avec `get`, `set`, `getAndSet` et `compareAndSet`, sans session. Utilisez le jeton opérateur.

```java
var actif = client.atomicReference("tarif-actif", Codec.TEXT);
if (actif.compareAndSet("2026-12", "2027-01")) System.out.println("Tarif 2027-01 en vigueur");
```

Le client n’envoie jamais deux fois une opération. Si la réponse à un changement se perd,
`UnknownOutcomeException` demande de relire la valeur avant de recommencer. Un serveur sans la capacité
`atomic-reference/1` fait lever `UnsupportedCapabilityException`, et rien ne change.

### Compte à rebours

`client.countDownLatch(nom)` donne le même [compte à rebours](../docs/reference/cluster.fr.md#comptes-à-rebours)
que sur un membre, avec `trySetCount`, `countDown`, `getCount` et `await`, sans session. Utilisez le jeton opérateur.

```java
var chargements = client.countDownLatch("chargements-2026-12-31");
if (!chargements.await(Duration.ofMinutes(5))) System.out.println("Il en manque " + chargements.getCount());
```

Une attente occupe une requête HTTP, 300 secondes au plus. Le client n’envoie jamais deux fois une opération. Si la
réponse à un `countDown` se perd, il lève `UnknownOutcomeException` : ne le rappelez pas, il compterait peut-être pour un
autre participant. Un serveur sans la capacité `count-down-latch/1` fait lever `UnsupportedCapabilityException`, et rien ne change.

### Requêtes et tâches

Pour interroger une map, utilisez `compute().query(plan, curseur, limite)`.
Pour compter ses entrées ou ses valeurs distinctes, appelez `compute().count(nom, action)`
avec `Compute.Action.COUNT` ou `Compute.Action.DISTINCT`.
Listez les applications avec `compute().applications()` et retirez une application
avec `compute().undeploy(id)`. Le déploiement d’un JAR passe par `admin().deploy(id, jar)`.

Pour [soumettre un calcul détaché](../legio-api/README.fr.md#calcul-détaché), conserver
l’identifiant avant l’appel à `compute().submitDetached(...)`. Une interruption
peut survenir après la prise en charge. La reprise utilise le même identifiant.
`compute().result(id)` renvoie un `JobResult` avec `value()` ou une
référence de map. Un résultat expiré lève `HttpStatusException` avec le statut 410.
`cancel` conserve l’identifiant. `removeJob` le libère.

Pour un [lot durable](../legio-batch/README.fr.md#lancer-sans-application-java), `DurableSubmissions.on(client)`
propose `freezeCode(jars)`, `freezeMap(map, nom)` et `submitDurable(demande)`. Après une
`UnknownOutcomeException`, renvoyez la même demande.

## Téléchargement de fichiers

`files(arbre).download(chemin, destination)` écrit d’abord dans un fichier temporaire du même dossier
(`.legio-*.part`). Une fois reçue la taille annoncée par `Content-Length`, il remplace la destination
d’un seul déplacement atomique, ou par un simple remplacement si le système de fichiers ne le
permet pas. Une coupure lève une `IOException`, laisse la destination intacte et supprime le
temporaire. L’appelant n’a rien à renommer.

Sans `Content-Length`, le client refuse le téléchargement avant d’écrire, car il ne
pourrait pas détecter une troncature. Vérifiez que le serveur envoie cet en-tête et
que les éventuels proxys le transmettent.

## Structures distribuées

Les services de [Legio](../legio-api/README.fr.md#services) rendent directement des valeurs Java.
Les méthodes de service susceptibles de contacter le serveur déclarent `IOException`
(dont `HttpStatusException`) et `InterruptedException`. Utilisez le même numéro de version des deux côtés.

```java
static void traiter(Legio client) throws Exception {
    var travaux = client.queue("jobs", 32);
    if (travaux.offer("lot 42")) {
        String prochain = travaux.poll(Duration.ofSeconds(5));
        if (prochain != null) System.out.println(prochain);
    }
    System.out.println(client.counter("lots").incrementAndGet());
}
```

Un compteur rend le total de la copie du serveur contacté. `client.counter("lots").session()` relit toujours ses propres
changements et ne recule pas quand le client change de serveur. Sinon, elle lève `StaleReplicaException`. Voir
[Compteurs et sessions](../docs/reference/services.fr.md#compteurs-et-sessions).

`offer` accepte aussi une durée et attend alors une place. C’est, avec `contains` et `size` d’un ensemble et `publishAll` d’un topic, une
[opération facultative](../docs/reference/services.fr.md#capacités-et-erreurs) du serveur. La page
[Collections et services](../docs/reference/services.fr.md) dresse la liste de ce que Nuntius propose et de ce qui
reste réservé aux membres.

`client.multiMap("commandes")` associe plusieurs valeurs distinctes à une clé, avec les exceptions non déclarées
des maps. C’est une opération facultative du serveur. Voir [MultiMap](../docs/reference/multimap.fr.md).

`client.ringBuffer("mesures", 1000)` lit et relit les derniers éléments par numéro de séquence, avec les exceptions non
déclarées des maps. C’est aussi une opération facultative du serveur. Voir [RingBuffer](../docs/reference/ring-buffer.fr.md).

`client.list("étapes")` lit et modifie une liste ordonnée par indice, et la parcourt page par page. C’est aussi une opération
facultative du serveur. Voir [List](../docs/reference/list.fr.md).

`client.objects()` liste, mesure et détruit les objets de tout type, sur les membres CP aussi, avec le jeton
opérateur. C’est une opération facultative du serveur. Voir [Objets distribués](../docs/reference/objects.fr.md).

Une file vide donne `null` après le délai demandé. Une chaîne vide reste une valeur.
Le délai maximal est de cinq minutes. En cas d’interruption après l’envoi, le serveur
peut déjà avoir retiré un élément. Évitez les relances automatiques des écritures.

## Événements en direct

```java
static long lire(Legio client, long curseur) throws Exception {
    try (var flux = client.topic("actu", 128).subscribe(curseur)) {
        while (true) {
            var evenement = flux.poll();
            if (evenement == null) continue;
            if (evenement.kind() == io.fginc.legio.api.Services.Kind.LOST) {
                System.err.println("Perte de messages, resynchronisation nécessaire");
            } else {
                System.out.println(evenement.value());
            }
            return evenement.cursor();
        }
    }
}
```

Commencez à `-1` pour lire le plus ancien message disponible. Le curseur retourné indique
le prochain message attendu. Un événement `LOST` indique une lacune, de taille inconnue
si `count()` vaut `-1`. Une map s’écoute avec `client.watch("cities", "FR")`.
Une clé `null` suit toute la map. Après une première connexion, une coupure réseau, dix secondes
sans ligne ou une réponse 5xx lors de la reprise déclenchent une nouvelle tentative avec un délai
croissant de 250 ms à 5 s. Un refus 401 ou 403 interrompt la lecture. Le client reprend à la
dernière trame complète.

`client.map("cities").addEntryListener(...)` appelle un écouteur pour toute la map, pour une clé ou pour un
`MapPredicate`, avec les codecs de la vue. C’est la même méthode que sur un membre. Voir
[Écouter depuis un client](../docs/reference/maps.fr.md#écouter-depuis-un-client). `replicatedMap(...)` a les mêmes méthodes,
`queue(...)` et `crdtSet(...)` ont [`addItemListener`](../docs/reference/services.fr.md#écouter-une-file-ou-un-ensemble). Chaque écouteur occupe
un flux et un thread jusqu’à `close()`, ou jusqu’à la fermeture du client. Voir aussi [le protocole et les pertes possibles](../legio-server/README.fr.md#événements-en-direct).

`client.map("orders").follow(prédicat, suiveur)` donne les entrées choisies puis leurs changements. Le module
[`legio-query-cache`](../legio-query-cache/README.fr.md) en fait une copie locale à lire. Quand le flux se coupe, tout est en doute
jusqu’au rechargement depuis un serveur prêt.

Pour être appelé à chaque message, inscrivez un écouteur :

```java
static void suivre(Legio client, long curseur) throws Exception {
    var actu = client.topic("actu", 128);
    try (var ecoute = actu.addMessageListener(curseur, message -> System.out.println(message.value()))) {
        actu.publishAsync("bonjour").whenComplete((sequence, erreur) -> System.out.println(sequence));
        attendre();
    }
}
```

L’écouteur reprend de lui-même après le dernier message traité, sur n’importe quel serveur prêt de la liste. Les rappels
s’exécutent sur un thread du client, réservé à cet écouteur. L’inscription lève une `IllegalArgumentException` si la
capacité diffère de celle du topic. Un refus définitif en cours de route parvient à `onEnd`. Gardez `message.cursor()`
pour reprendre après un arrêt : les positions nommées restent réservées aux membres. Voir
[Écouter un topic](../docs/reference/services.fr.md#écouter-un-topic).

## Configuration

Passez l’URL du serveur, en `URI` ou en texte, et le jeton à `Nuntius.connect`. Sans jeton, l’accès est anonyme.

```java
try (Legio client = Nuntius.connect("http://localhost:8080", System.getenv("LEGIO_HTTP_TOKEN"))) {
    System.out.println(client.map("cities").get("FR"));
}
```

Le texte désigne un seul serveur et commence par `http://` ou `https://`, sinon `connect` lève une
`IllegalArgumentException`. Pour plusieurs serveurs, passez une [liste](#bascule-entre-serveurs).

Pour accepter une autorité de certification privée sur ce client, passez un
`javax.net.ssl.SSLContext` initialisé dans `context`. Chaque réglage est facultatif.
La même configuration accepte une URI ou une liste et s’applique aussi aux sondes
de disponibilité. Elle conserve les réglages de la JVM.

```java
var config = new io.fginc.legio.nuntius.NuntiusConfig()
        .connectTimeout(java.time.Duration.ofSeconds(3))
        .requestTimeout(java.time.Duration.ofSeconds(12))
        .sslContext(context);
try (Legio client = config.connect(URI.create("https://a.example"), System.getenv("LEGIO_HTTP_TOKEN"))) {
    System.out.println(client.map("cities").get("FR"));
}
```

Par défaut, le client dispose de cinq secondes pour établir une connexion, de 30 secondes
pour une requête de map, d’une minute pour un appel portable comme une opération sur
un compte à rebours et d’une heure pour un traitement par lots.
`requestTimeout` fixe un délai de base commun à chaque requête HTTP. Nuntius y ajoute
l’attente explicite demandée au serveur, par exemple pour lire une file ou acquérir
un verrou. Les sondes de disponibilité et la fermeture d’une session gardent leurs
plafonds plus courts. Le délai ne limite pas la durée d’inactivité d’un flux d’événements ouvert.

## Voir aussi

[Référence](../docs/reference/compute.fr.md#code-et-langages) · [ARCHITECTURE.md](../docs/ARCHITECTURE.fr.md) (Clients HTTP v1) ·
démos de [`legio-examples`](../legio-examples/README.fr.md) : `nuntius` (ce client), `client-v1` (le protocole v1) ·
la commande [`legio`](../legio-cli/README.fr.md), bâtie sur ce client.

## Bascule entre serveurs

Passez une liste d’origines de confiance du **même cluster**, toutes en HTTPS
(HTTP sur la boucle locale). L’appartenance au cluster relève de la configuration.

```java
var serveurs = java.util.List.of(URI.create("https://a.example"), URI.create("https://b.example"));
try (Legio client = Nuntius.connect(serveurs, System.getenv("LEGIO_HTTP_TOKEN"))) {
    System.out.println(client.map("cities").get("FR"));
}
```

Avec une liste, même d’une seule adresse, chaque nouvel appel commence par un aller-retour
anonyme sur `GET /health/ready` (deux secondes au plus par candidat). Le client essaie d’abord
le dernier serveur retenu, puis les autres dans l’ordre circulaire, une fois chacun. Il exige
un statut 200 et l’en-tête `X-Legio-Protocol: nuntius/1`. Une réponse 401 ou 403 interrompt
la sélection. Si aucun serveur ne convient, une `LegioException` précède tout envoi métier.
L’appel suivant réévalue la disponibilité. La forme directe `connect(URI, token)` reste sans sonde.

Pour une [opération facultative](../docs/reference/maps.fr.md#capacités-dun-serveur), la sélection écarte
aussi les serveurs qui ne l’annoncent pas. Sans candidat, `UnsupportedCapabilityException` précède
tout envoi. La forme directe envoie l’opération : un serveur plus ancien la refuse sans rien écrire et
le client lève la même exception.

Une panne après la sonde peut laisser le résultat d’une écriture inconnu. Nuntius ne renvoie
jamais cette opération au secours. Une session CP et un abonnement SSE restent sur leur serveur
d’origine, y compris à la reconnexion du flux. Pour une opération visant un nœud précis
(maintenance, état local, parcours local), utilisez la forme directe ou une liste à une adresse.

## Injection dans une application Java 21

Choisissez une dépendance pour votre application. Ces modules utilisent la version de Legio
et fournissent un singleton accessible sous les types `io.fginc.legio.api.Legio` et
`io.fginc.legio.nuntius.Nuntius`. Le conteneur ferme le client à l’arrêt. Le code métier peut donc
recevoir `Legio` par constructeur et conserver les mêmes appels qu’avec un membre embarqué.

| Application | Dépendance Gradle Kotlin | Exemple d’injection |
| --- | --- | --- |
| Spring Boot 4 | `implementation("io.fginc.legio:legio-nuntius-spring-boot-starter:$legioVersion")` | `@org.springframework.stereotype.Service` |
| Quarkus 4 avec ArC | `implementation("io.fginc.legio:legio-nuntius-quarkus:$legioVersion")` | `@jakarta.inject.Singleton` |

Dans `application.properties`, indiquez une ou plusieurs origines du même cluster.
Définissez `LEGIO_CLIENT_TOKEN` dans le gestionnaire de secrets de l’application si
le serveur exige un jeton. Cette variable correspond à la propriété `legio.client.token`.

```properties
legio.client.servers=https://a.example,https://b.example
legio.client.connect-timeout=PT3S
legio.client.request-timeout=PT12S
```

Les deux délais sont facultatifs et prennent des durées positives au format ISO 8601.
Pour fournir un `SSLContext`, déclarez un bean Spring avec `@Bean("legioClientSslContext")`
ou un producteur Quarkus avec `@Produces @Named("legioClientSslContext")`.
En l’absence de ce bean, le client utilise les réglages TLS du JDK.

Exemple pour Spring Boot. Avec Quarkus, remplacez `@Service` et son import
par `@jakarta.inject.Singleton`.

```java
import io.fginc.legio.api.Legio;
import org.springframework.stereotype.Service;

@Service
public class Capitales {
    private final Legio legio;

    public Capitales(Legio legio) {
        this.legio = legio;
    }

    public String lire(String pays) {
        return legio.map("cities").get(pays);
    }
}
```

- **Spring Boot** active la configuration quand `legio.client.servers`
  est renseigné et laisse la priorité à un bean `Legio` fourni par l’application.
- **Quarkus** découvre le producteur CDI dans le JAR. Les serveurs sont requis à la
  première injection. Le producteur de réserve laisse la priorité au bean de l’application.
- Les deux intégrations utilisent la [bascule entre serveurs](#bascule-entre-serveurs).
  Les appels HTTP sont synchrones. Exécutez-les sur un thread autorisant les opérations bloquantes.
- Pour démarrer un membre Spring Boot sous Java 25 avec le cache Spring, choisissez le
  [starter embarqué](../legio-spring-boot-starter/README.fr.md). Ajouter les deux starters
  démarrerait aussi un membre avec la configuration par défaut.
