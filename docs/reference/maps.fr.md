[Guide de Legio](../README.fr.md) / [Référence](../REFERENCE.fr.md) · [English](maps.md)

<!-- À garder synchronisé avec maps.md. -->

# Maps

Les réglages et les garanties des maps : cohérence, lots, expiration, persistance, requêtes, écouteurs et near cache.

## Le même code sur un membre et sur un client

`Legio.map(...)` donne une `io.fginc.legio.api.LegioMap`, le contrat commun. Le code écrit avec elle
tourne sans changement sur un membre de données, un membre lite et [Nuntius](../../legio-nuntius/README.fr.md), le client HTTP.

```java
static boolean reserve(Legio legio, int seat, String who) {
    LegioMap<Integer, String> seats = legio.map("seats", Codec.INTEGER, Codec.TEXT);
    return seats.putIfAbsent(seat, who, Duration.ofMinutes(5));
}

try (LegioNode node = LegioNode.start(); Legio client = Nuntius.connect(uri, token)) {
    reserve(node, 12, "Ada");       // true
    reserve(client, 12, "Grace");   // false: same map, same answer
    MemberMap<Integer, String> local = node.map("seats", Codec.INTEGER, Codec.TEXT);
    local.localKeySet();            // only on a member
}
```

Trois types portent le nom de « map ». Choisissez selon les besoins du code :

| Type | Obtenu avec | Valeurs | Usage |
|---|---|---|---|
| `io.fginc.legio.api.LegioMap` | `legio.map(nom…)` | du texte, par un `Codec` | code métier qui tourne partout |
| `io.fginc.legio.MemberMap` | `node.map(nom…)` | les mêmes | le même, plus ce que ce membre détient |
| `io.fginc.legio.LegioMap` | `node.memberMap(nom)` | des objets Java, par le `Serializer` | vues de `ConcurrentMap`, traitements, requêtes |

| Opération | Membre | Membre lite | Nuntius |
|---|---|---|---|
| `get`, `containsKey`, `put`, `remove`, `size`, `clear` | oui | oui | oui, `clear` réservé à l'opérateur |
| `putIfAbsent`, `replace`, `remove` conditionnel | oui | oui | oui |
| `put` avec une durée de vie | oui | oui | oui |
| `putIfAbsent` avec une durée de vie | oui | oui | capacité `map-put-if-absent-ttl/1` |
| `put` et `putIfAbsent` avec une durée de vie et une inactivité | oui | oui | capacité `map-max-idle/1` |
| `setTtl` | oui | oui | capacité `map-set-ttl/1` |
| `getAll`, `putAll`, `removeAll`, `page` | oui | oui | oui |
| `removeAll` avec un `MapPredicate` | oui | oui | capacité `map-remove-all-predicate/1`, réservé à l'opérateur |
| `executeOnEntries` avec un `MapPredicate` | oui | oui | capacité `map-execute-on-entries/1`, réservé à l'opérateur avec un jeton |
| `getAsync`, `putAsync`, `setAsync`, `removeAsync`, `deleteAsync`, `putAllAsync` | oui | oui | oui |
| `addEntryListener` sur la map, une clé ou un `MapPredicate` | oui | oui | capacité `map-entry-listener/1` |
| `evict`, `evictAll` | oui | oui | capacité `map-evict/1`, `evictAll` réservé à l'opérateur |
| `putTransient` | oui | oui | capacité `map-put-transient/1` |
| `flush` | oui | oui | capacité `map-flush/1`, réservé à l'opérateur |
| `loadAll(keys, replaceExisting)` | oui | oui | capacité `map-load-keys/1` |
| `follow`, et la [vue locale par requête](#vue-locale-par-requête) | oui | oui | capacité `map-follow/1` |
| `localKeySet`, `localStats`, `addLocalEntryListener` | oui | oui, vides | non |
| `partitionOf`, `ownerOf` | oui | oui | non, voir `observe().route` |
| `memberMap` : `compute`, `merge`, traitements, requêtes, `addEntryListener` sur des objets Java | oui | oui | non, voir `compute()` et `watch` |

**Limites et garanties.** Elles sont les mêmes dans tous les modes, sauf mention contraire.

| Sujet | Règle |
|---|---|
| Clés et noms | texte non vide sans caractère de contrôle, autre que `.` et `..` ; les noms réservés sont refusés |
| Lots et pages | 64 entrées au plus, vérifiées avant la première écriture ; chaque clé est atomique, pas le lot |
| Codecs | s'exécutent dans la JVM appelante ; une même clé doit toujours donner le même texte |
| Cohérence | `map(nom, niveau)` vaut pour les opérations sur clé et les lots ; `size`, `clear` et `page` gardent leur portée |
| Valeur qui n'est pas du texte | `ClassCastException`, rien n'est écrit ; `putIfAbsent` répond `false` |
| Argument invalide | `IllegalArgumentException` ou `NullPointerException`, avant tout envoi |
| Réponse perdue à une écriture | `UnknownOutcomeException` : relire avant de réessayer |
| Refus ou cluster injoignable | `LegioException` ; avec Nuntius, sa cause peut être une `HttpStatusException` |
| Taille en HTTP | le serveur limite aussi [les clés et les corps](../../legio-server/README.fr.md) ; un membre non |

### Capacités d'un serveur

Un client peut être plus récent que son serveur. Le protocole de base, `nuntius/1`, contient toutes les opérations
sans capacité. Une opération ajoutée ensuite porte un nom avec sa version, dans `Capabilities`. Le serveur
annonce ses noms, sans jeton, dans l'en-tête `X-Legio-Capabilities` de `GET /health/ready`.

```java
boolean reserved = legio.capabilities().contains(Capabilities.MAP_PUT_IF_ABSENT_TTL)
        ? seats.putIfAbsent(12, "Ada", Duration.ofMinutes(5))
        : seats.putIfAbsent(12, "Ada");
```

Vérifier d'abord est facultatif. Sur un serveur qui n'a pas l'opération, l'appel lève une
`UnsupportedCapabilityException` et ne change rien. Avec plusieurs serveurs, Nuntius en choisit un qui
la propose. Si aucun serveur ne parle `nuntius/1`, chaque appel lève une `LegioException` avant l'envoi.
Un membre offre toujours toutes les capacités de sa version.

### Opérations asynchrones

Chacune des six opérations rend un `CompletableFuture`. Elles donnent les mêmes résultats que `get`, `put`, `remove` et
`putAll`, avec le même niveau de cohérence, le même near cache, le même chiffrement, les mêmes écouteurs et le même
`MapStore`. `setAsync` se termine sans la valeur précédente et `deleteAsync` dit si la clé était présente.

```java
LegioMap<Integer, Long> stock = legio.map("stock", Codec.INTEGER, Codec.LONG);     // a member, or Nuntius
CompletableFuture<Long> before = stock.putAsync(12, 4L);                          // the previous value, or null
before.thenCompose(previous -> stock.getAsync(12))                                // sent after the answer to the put
        .orTimeout(2, TimeUnit.SECONDS)
        .whenComplete((current, failure) -> {
            if (failure == null) show(current);
            else log.warn("Stock 12 not updated or not read", failure);
        });
stock.putAllAsync(Map.of(13, 8L, 14, 0L)).join();                                 // at most 64 entries
```

| Sujet | Règle |
|---|---|
| Vos fonctions de rappel | ne tournent jamais sur un thread du réseau ou d'une partition : elles peuvent attendre, ou appeler la map |
| Opérations en cours | 1 024 par membre ou client, toutes maps confondues (`LegioMap.MAX_ASYNC`) ; un lot compte pour une |
| Au-delà de 1 024 | le futur échoue aussitôt avec une `RejectedExecutionException` et rien n'est envoyé : attendre qu'une opération finisse |
| Argument invalide | levé par l'appel lui-même, avant qu'un futur existe |
| Délais | ceux de l'appel synchrone : `operationTimeout` sur un membre, 30 s par requête avec Nuntius |
| Réponse perdue à une écriture | le futur échoue avec une `UnknownOutcomeException` : relire avant de réessayer |
| `cancel` | n'empêche qu'une opération qui n'a pas commencé ; une opération envoyée continue et peut encore écrire |
| `putAllAsync` qui échoue | une partie des entrées peut être écrite, comme avec `putAll` |
| Membre ou client fermé | les opérations en cours se terminent : aucune ne laisse son futur en attente |

- **Ordre.** Deux opérations en cours n'ont aucun ordre entre elles, même sur la même clé. Pour écrire l'une après
  l'autre, enchaînez-les avec `thenCompose`, comme ci-dessus.
- **`orTimeout` et `cancel` n'agissent que sur le futur.** L'opération garde sa place parmi les 1 024 jusqu'à sa fin, et
  une écriture dont le futur a expiré peut avoir été appliquée.
- **Threads d'un membre.** Aucun thread n'est retenu pendant qu'un autre membre prépare sa réponse. Quand ce membre est
  lui-même le primaire de la clé, l'opération retient un thread virtuel le temps du `MapStore` et des sauvegardes. Une
  pause avant une nouvelle tentative, et la première lecture d'une map avec near cache, en retiennent un aussi.
- **Avec Nuntius.** 64 requêtes au plus partent en même temps, car chacune occupe une connexion HTTP. Les autres
  attendent leur tour dans l'ordre, hors des 30 s. Les fonctions de rappel tournent sur des threads virtuels à partir de
  Java 21, et sur le pool commun de la JVM avec Java 17 : donnez alors votre propre exécuteur aux longues, avec
  `thenAcceptAsync`.
- **Serveur plus ancien.** Ces opérations emploient les requêtes des opérations synchrones : elles ne demandent aucune
  capacité.
- **`memberMap`** a les six mêmes opérations sur des objets Java. Son `putAllAsync` accepte un nombre quelconque
  d'entrées et les envoie par membre, comme [`putAll`](#parcours-et-écritures-en-lot).

### Passer de `memberMap` au contrat commun

`map()` et `memberMap()` continuent de fonctionner côte à côte, et la `LegioMap` du cœur reste une `ConcurrentMap`.
Quatre signatures ont le même nom et un autre résultat, le compilateur signale donc la plupart des écarts :

| `memberMap` (`ConcurrentMap`) | `map` (contrat commun) |
|---|---|
| `putIfAbsent(k, v)` rend la valeur présente, ou `null` s'il a inséré | rend `true` s'il a inséré |
| `replace(k, v)` rend la valeur précédente, ou `null` | rend `true` s'il a remplacé |
| `remove(k, v)` et `replace(k, a, b)` comparent avec `equals` | comparent le texte encodé |
| `putAll` et `getAll` acceptent un nombre quelconque d'entrées | 64 entrées au plus : découper les lots plus grands |

Pour connaître la valeur présente après un `putIfAbsent` refusé, lisez-la avec `get` : une autre écriture a pu
avoir lieu entre les deux.

Les octets stockés disent s'il faut déplacer les données :

- **`memberMap` avec des clés et valeurs `String`** : rien à copier. `map(nom)` lit et écrit les mêmes entrées.
- **Autres types** : les valeurs sont des objets Java, qu'un client ne peut pas lire. Copiez-les une fois dans une
  nouvelle map avec des codecs, puis basculez les lecteurs et les écrivains.

```java
LegioMap<Integer, Order> before = node.memberMap("orders");
MemberMap<Integer, Order> after = node.map("orders-v2", Codec.INTEGER, ORDER_CODEC);
before.forEach(after::putIfAbsent);   // keeps what the new version has already written
```

La copie donne à chaque entrée la durée de vie configurée pour la nouvelle map, et elle manque les écritures faites
pendant ce temps dans l'ancienne : arrêtez-les d'abord.

## Cohérence par opération

Avec [l’API commune](../../legio-api/README.fr.md#maps-typées), indiquez le niveau de cohérence
à l’ouverture de la map avec `legio.map("commandes", Consistency.QUORUM)`.
Sur un membre, vous pouvez aussi le choisir pour chaque opération avec `withConsistency`.
L’exemple utilise `io.fginc.legio.LegioMap` et `io.fginc.legio.api.Consistency`.

```java
LegioMap<String, String> commandes = legio.memberMap("commandes");
commandes.withConsistency(Consistency.QUORUM).set("42", "payée");
String etat = commandes.withConsistency(Consistency.ALL).get("42");
```

Le niveau s’applique aux opérations sur une clé de la vue renvoyée. La map d’origine,
les parcours, `clear` et les statistiques gardent leur fonctionnement. Sans niveau explicite,
le primaire attend les tentatives de réplication, au plus `callTimeout / 2`, et tolère les échecs
de sauvegarde : une sauvegarde figée reçoit l'écriture plus tard.
Tous les membres doivent partager la même configuration de réplication et prendre en
charge les niveaux demandés.

Sur une map non persistante, `clear()` attend que toutes les copies actuelles de chaque partition
confirment le vidage. Pendant `tombstoneTtl` (10 minutes par défaut), ces copies refusent les
anciennes entrées encore en transit. Une écriture concurrente peut rester. Si le délai expire,
certaines partitions peuvent déjà être vides. Un stockage externe peut toujours recharger ses valeurs.

| Niveau | Réponses nécessaires, primaire inclus | Pour deux sauvegardes |
|---|---|---|
| `ONE` | Primaire seul, réplication asynchrone | 1 |
| `QUORUM` | Majorité stricte des `1 + backupCount` copies configurées | 2 |
| `ALL` | Toutes les copies configurées | 3 |
| `AVAILABLE` | Toutes les copies que les membres présents permettent | 3, ou moins dans un cluster plus petit |

Le seuil reste fixe pendant une coupure. Une lecture renforcée répare les différences
observées selon la version la plus récente, suppressions comprises. Avec `set`, seule
l’écriture attend des accusés. Les opérations qui examinent une valeur précédente
la réconcilient avant de décider. En cas de `LegioException`, une écriture peut avoir
été appliquée partiellement. Relisez avant de décider de réessayer.
Le primaire refuse une tentative d’écriture si une version plus récente que l’horodatage
de départ existe déjà et si l’âge apparent de la tentative **atteint ou dépasse**
`callTimeout`. Il compare son horloge à la partie physique de l’horodatage d’envoi.
Avec un délai de 100 ms, 10 ms de trajet et un primaire en avance de 90 ms, ce refus
peut donc survenir avant l’expiration de l’appel. Avant d’appliquer une tentative aussi âgée,
le primaire interroge ses copies de secours : une version plus récente sur l’une d’elles la
fait refuser de même. Si aucune ne confirme qu’il est toujours le primaire de la partition,
il ne l’applique pas et l’appelant qui attend encore réessaie. Un membre figé puis déclaré mort
n’applique donc pas, à son réveil, les écritures que d’autres membres lui ont envoyées et qui
attendaient dans ses connexions, groupées ou non.
Le délai `callTimeout` vaut 5 s par défaut et doit atteindre au moins 1 ms. Le membre contrôle
ses minuteries tous les quarts de ce délai, avec un intervalle plafonné à 250 ms.
Un membre arrêté au moins `callTimeout` (`SIGSTOP`, pause du processus, minuteries bloquées,
tâches de calcul qui occupent tous les fils porteurs sans rendre la main)
n’écrit rien pendant `callTimeout` après son réveil. Comme point d’entrée ou comme primaire, il
refuse les écritures, `clear` et les lectures qui chargent depuis le store de la map
(`LegioException`, HTTP 503). Les requêtes reçues avant l’arrêt, que leurs appelants ont
abandonnées, ne sont donc pas appliquées avec une date du réveil. Les lectures simples restent
servies, éventuellement périmées jusqu’à la mise à jour de sa vue. Le délai se mesure depuis
le dernier contrôle. Un membre seul dans sa vue n’est pas concerné.
Sans copie de secours (`backupCount` à 0), le primaire ne peut interroger que sa propre copie. Sans version plus
récente et avec une copie de secours qui répond, le décalage seul ne déclenche pas ce refus.
Synchronisez les horloges bien en deçà de `callTimeout`.
Un délai HTTP plus court ne garantit pas l’annulation de l’écriture.

Sur les routes HTTP d’une entrée (`/maps/…` ou `/v1/maps/…/entries/…`), envoyez
`X-Legio-Consistency: QUORUM` pour demander le même seuil. Le serveur confirme le
niveau en réponse et renvoie HTTP 503 si le seuil ne peut pas être atteint.
Le code de la réponse dit ce qu’est devenue une écriture : après `unavailable`, rien n’a été écrit. Après
`unknown_outcome`, elle a pu être appliquée, par exemple sur le seul primaire : relisez avant de réessayer.

**Réponse perdue.** Une opération sur une clé s'applique au plus une fois. Si le primaire est
injoignable avant l'envoi, l'appelant attend le primaire suivant. Si la requête est partie sans
réponse dans `callTimeout`, seules les lectures et les opérations `set` sans niveau explicite
repartent. Les opérations `put`, `putIfAbsent`,
`replace`, `remove`, `setTtl`, `compute`, `merge` et `executeOnKey` lèvent une `UnknownOutcomeException`
(une `LegioException`) : l'écriture a pu être appliquée, relisez avant de réessayer. Un second envoi
répondrait d'après l'entrée que le premier a écrite (`putIfAbsent` rendrait sa propre valeur,
`merge` compterait deux fois). Pour `set`, chaque copie de la partition garde un reçu de
l'écriture : le primaire l'enregistre en l'appliquant et l'envoie aux sauvegardes avec la copie.
Une relance est reconnue, même après un remplacement, une suppression ou `clear`, et même si une
sauvegarde est devenue primaire entre-temps : elle répond comme la première tentative, n'écrit
rien et ne produit pas de second événement. `set` ne lève `UnknownOutcomeException` que si
aucune copie ne peut plus dire si la tentative perdue a été appliquée : reçu oublié (plus de 1 024
écritures dans la partition depuis, ou 2 × `operationTimeout` + `callTimeout` écoulés, 45 s par
défaut), copie revenue du disque après un redémarrage
sans autre copie, ou copie qui ne l'a jamais reçue (sauvegarde injoignable remise à niveau plus
tard, perte de toutes les copies).

<a id="arret-propre"></a>
**Arrêt propre.** `shutdown()` ne perd aucune réponse : le membre qui part répond aux écritures qu'il a
reçues, et l'appelant renvoie les autres au propriétaire suivant, car il sait qu'elles n'ont pas été
exécutées. Sur le membre qui part, les appels en cours se terminent et les nouveaux lèvent une
`LegioException` (« Legio node is stopped ») sans rien écrire. L'arrêt attend ces réponses au plus un
`callTimeout`. `UnknownOutcomeException` reste possible si un membre est figé pendant l'arrêt ou si une
opération dure plus que `callTimeout`. Une écriture à niveau `QUORUM` ou `ALL` peut toujours lever `NotEnoughCopiesException` tant que la copie
partie n'est pas remplacée.

**Valeurs comparées par `equals`.** `replace(k, ancienne, nouvelle)` et `remove(k, v)` comparent
d'abord les octets sérialisés sur le primaire ; s'ils diffèrent, le primaire rend la valeur qu'il a
trouvée, comparée par `equals` dans la JVM, puis remplacée seulement si l'entrée garde ces octets. Une
valeur dont la sérialisation n'est pas unique (un `HashSet` dans un objet `Serializable`, un
ensemble dans un autre ordre) se compare donc comme en Java, et `compute` et `merge` se terminent.
Une valeur différente donne `false` sans aller-retour de plus.

Les envois manqués sont rejoués depuis la mémoire du primaire. Si le primaire tombe avant
la réplication, `ONE` peut perdre une écriture. Les seuils ne remplacent pas un consensus.
Essayez `./gradlew demo -Pdemo=consistency`.

## Parcours et écritures en lot

```java
MapPage<Map.Entry<String, Order>> page = orders.page(null, 500);   // 500 entrées au plus
while (page.hasNext()) {
    page = orders.page(page.next(), 500);                          // la suite, d'où l'on s'était arrêté
}
for (Order o : orders.values()) { … }                              // même lecture, page par page
orders.putAll(nouvelles);                                          // une requête par membre (≈ 1 Mio par envoi)
```

- **Par pages.** `entrySet()`, `keySet()`, `values()` et leurs itérateurs lisent la map page par
  page pendant qu'on les parcourt : 100 entrées d'abord, puis quatre fois plus à chaque page,
  jusqu'à 10 000. `page(curseur, limite)` donne une page à la fois et le curseur de la suivante
  (`next()`, `null` à la fin), un texte opaque à repasser tel quel, même à un autre membre ou par
  HTTP. Une page peut compter moins d'entrées que la limite et avoir une suite (elle s'arrête avant
  une partition pas encore lisible) : seul `next() == null` marque la fin. Seule la page en cours
  est en mémoire dans la JVM, et chaque membre en envoie au plus une. Le membre qui sert une partition
  garde ses clés en ordre pendant qu'on la lit, jusqu'à sa fin ou 10 s sans lecture : environ 40 octets
  de tas par entrée, plus la clé pour une map hors tas. La première page trie ces clés ; les suivantes ne
  lisent que leurs propres entrées.
  L'ordre est celui des partitions, puis des octets des clés, pas celui des clés. Une entrée
  présente du début à la fin du parcours est lue exactement une fois, même si des partitions
  changent de membre entre deux pages ; une entrée écrite ou supprimée pendant le parcours peut
  l'être ou non. `size()` d'une vue est `size()` de la map. `describePage(curseur, limite, filtre)`
  fait de même avec le rendu texte des consoles et ne garde que les entrées que le filtre accepte.
- **`putAll`** regroupe les entrées par partition et par membre : une requête par membre et
  par envoi d'environ 1 Mio de clés et de valeurs, au lieu d'une par clé. Chaque clé est écrite comme par
  `set` : atomique à elle seule, pas l'ensemble de l'appel, et sans lire l'ancienne valeur. Sur une
  map persistante en `persistenceSync=always`, chaque copie attend le disque une fois par partition et
  par envoi, pas une fois par entrée : préférez `putAll` à une suite de `set`. Comme
  `set`, une réponse perdue fait renvoyer le lot sans niveau explicite : une clé déjà écrite par la
  première tentative n'est pas réécrite (pas de second événement), et une tentative en retard
  n'écrase pas une écriture plus récente, y compris après un changement de primaire. Une clé
  dont le résultat est incertain (mêmes cas que `set`) fait lever `UnknownOutcomeException` pour
  le lot. Avec un niveau (`withConsistency`), cette exception intervient dès qu'une réponse est
  perdue. Une partie des entrées a pu être écrite.

## Expiration, taille maximale et statistiques

Chaque map peut avoir ses réglages (`MapConfig`), donnés par code et identiques sur tous les nœuds :

```java
LegioConfig config = LegioConfig.builder()
        .map("sessions", MapConfig.builder().maxIdle(Duration.ofMinutes(30)).build())
        .map("cache-*", MapConfig.builder()                  // toute map dont le nom commence par cache-
                .timeToLive(Duration.ofMinutes(5))
                .maxSize(100_000)
                .evictionPolicy(EvictionPolicy.LFU)
                .build())
        .build();

LegioMap<String, Token> tokens = legio.memberMap("tokens");
tokens.put("t-1", token, Duration.ofSeconds(30));       // TTL de cette entrée
tokens.set("t-2", token, Duration.ofSeconds(30));       // idem, sans renvoyer l'ancienne valeur
tokens.putIfAbsent("t-3", token, Duration.ofMinutes(1));
MapStats stats = tokens.stats();                          // somme sur le cluster ; localStats() : ce nœud
```

| Réglage | Défaut | Rôle |
|---|---|---|
| `timeToLive` | `0` (jamais) | Durée de vie d'une entrée écrite sans TTL. Chaque écriture sans TTL repart de ce délai |
| `maxIdle` | `0` (jamais) | Une entrée ni lue ni écrite pendant ce délai expire |
| `maxSize` | `0` (sans limite) | Entrées gardées comme primaire par chaque membre de données |
| `evictionPolicy` | `LRU` | Entrée évincée au-delà de `maxSize` : `LRU`, `LFU` ou votre `EvictionPolicy` |
| `storage` | `HEAP` | `OFF_HEAP` : entrées en mémoire native, hors du tas (module `legio-offheap` ; voir [Stockage hors tas](#stockage-hors-tas)) |
| `encrypted` | `false` | Chiffre la map dans la JVM qui écrit (voir [Chiffrement](security.fr.md#chiffrement)) |
| `encryptKeys` | `true` | Map chiffrée : stocke le HMAC des clés au lieu des clés ; `false` les laisse en clair |
| `store` | aucun | Stockage externe derrière la map (`MapStoreConfig`, voir [Map devant une base de données](#map-devant-une-base-de-données)) |
| `index(attribut, type)` | aucun | Index local d'un attribut des valeurs, `HASH` (égalité) ou `SORTED` (égalité et intervalles), pour les [requêtes](#requêtes) ; refusé sur une map chiffrée |
| `nearCache(NearCacheConfig)` | aucun | Cache local des entrées lues, dans la JVM qui lit (voir [Near cache](#near-cache)) |
| `minClusterSize` | `0` (sans protection) | Membres de données qu'un membre doit voir pour servir les opérations protégées de la map ([protection split brain](cluster.fr.md#protection-split-brain)) |
| `quorumOn` | `WRITES` | Opérations protégées par `minClusterSize` : `WRITES`, `READS` ou `READS_AND_WRITES` |
| `conflictResolver` | `latestWins()` | Règle qui départage deux copies divergentes d'une entrée : `ConflictResolver.highest(ordre)`, `merging(fusion)` ou la vôtre ([conflits entre copies](cluster.fr.md#conflits-entre-copies)) ; refusé sur une map chiffrée |

Un nom de map peut finir par `*` (`"cache-*"`, `"*"` pour toutes) ; le nom exact l'emporte, puis le
motif le plus long. `put(k, v, Duration.ZERO)` écrit une entrée qui n'expire jamais, quel que soit
le TTL de la map. Les motifs ne s'appliquent pas aux maps réservées de Legio (nom commençant
par `__legio`, comme celles des fichiers) : un `"*"` avec TTL ou taille maximale n'efface pas de
fichiers.

- **TTL** : l'instant d'expiration est fixé par le primaire à l'écriture et copié avec l'entrée ;
  primaire et copies sont d'accord, y compris après la panne du primaire. Gardez les horloges
  synchronisées (NTP) bien en deçà du plus petit TTL utilisé.
- **Inactivité** : les lectures sont suivies par le primaire de la clé. Après une reprise (panne,
  départ), le nouveau primaire compte l'inactivité à partir de sa reprise : une entrée inactive peut
  alors vivre jusqu'à `maxIdle` de plus, jamais de moins.
- Une entrée expirée est invisible tout de suite pour toutes les opérations (`get`, `size`,
  `putIfAbsent`…) ; une purge de fond libère ensuite sa mémoire. Sur chaque membre, la purge fait le tour de toutes
  les entrées des maps concernées, 10 000 par seconde. Au-delà de 300 000 entrées, elle accélère pour qu'un tour dure
  toujours environ 30 secondes (une minute au plus quand de nouvelles entrées arrivent sans cesse). Elle ne dépasse pas
  un million d'entrées par seconde : au-delà de 30 millions d'entrées par membre, un tour dure plus longtemps. La
  [mesure](observability.fr.md) `legio_expiry_lag_seconds` donne ce temps. La purge saute les maps qui respectent
  leur limite de taille et n’ont ni entrée qui puisse expirer ni suppression récente.
- **Éviction** : approximative, comme Redis ou Hazelcast. Le primaire tire 15 entrées au hasard et
  évince celle que désigne la politique. La limite est tenue par partition (`maxSize` divisé par le
  nombre de partitions primaires du membre, avec un minimum d’une entrée par partition).
  Après une migration, un membre peut dépasser temporairement sa limite. La purge de fond
  applique progressivement la même politique d’éviction, même sans nouvelle écriture.
  Choisissez `maxSize` bien plus grand que le nombre de partitions (271). Réservez l’éviction aux
  caches. Si une copie de secours manque l’avis d’éviction pendant une coupure réseau, elle peut
  encore détenir la valeur. À la reconnexion, la comparaison des copies peut réintroduire cette
  valeur sur le primaire, même sans nouvelle écriture de l’application.
- **Statistiques** (`MapStats`) : entrées (primaires et copies), mémoire estimée, lectures trouvées
  ou non, écritures, suppressions, expirations, évictions, traitements (entry processors),
  événements envoyés aux écouteurs, écouteurs enregistrés. Les compteurs sont tenus par le primaire
  qui exécute l'opération, depuis le démarrage du nœud.

### Limites d'une entrée

Une entrée peut avoir sa propre durée de vie et sa propre inactivité, et sa durée de vie peut changer sans la valeur :

```java
LegioMap<String, Session> sessions = legio.memberMap("sessions");
sessions.put("s-1", session, Duration.ofHours(8), Duration.ofMinutes(20)); // 8 h au plus, 20 min sans usage
sessions.setTtl("s-1", Duration.ofHours(1));                              // 1 h à partir de maintenant, même valeur
sessions.setTtl("s-1", Duration.ZERO);                                    // plus de durée de vie, toujours 20 min d'inactivité
```

`put`, `set`, `putIfAbsent` et `putChecked` acceptent les deux durées ; `put`, `putIfAbsent` et `setTtl` existent
aussi dans le [contrat commun](#le-même-code-sur-un-membre-et-sur-un-client).

| Sujet | Règle |
|---|---|
| Deux limites | l'entrée expire à la première atteinte |
| Entrée ou map | ce que donne l'écriture l'emporte sur `MapConfig`, en plus long comme en plus court ; une écriture qui ne donne rien reprend les réglages de la map |
| `put` avec une durée de vie seule | l'inactivité de la map s'applique |
| Zéro | pas de limite de ce type, quels que soient les réglages de la map |
| Négatif ou `null` | `IllegalArgumentException` ou `NullPointerException`, avant tout envoi |
| Moins de 1 ms | arrondi à 1 ms |
| `putIfAbsent` refusé | l'entrée présente garde ses deux limites, et rien n'est renouvelé |

**Ce qui renouvelle l'inactivité.** Toutes les écritures, `setTtl` compris, et les lectures d'une clé : `get`, `getAll`
et `containsKey`, à tous les niveaux de cohérence. Les parcours, les pages, les requêtes, `size`, les écritures
conditionnelles refusées et les traitements qui n'écrivent rien ne la renouvellent pas. Une lecture servie par un
[near cache](#near-cache) non plus : sa copie vit au plus la durée d'inactivité, puis la lecture suivante
atteint le primaire. Aucune lecture n'est envoyée aux copies de secours.

**`setTtl(clé, durée)`.** La durée de vie compte à partir de l'appel, pas de la dernière écriture.

- L'opération s'exécute sur le primaire en une étape : `true` si l'entrée était là. Si elle est absente, supprimée ou
  déjà expirée, `false` et rien ne change : `setTtl` ne fait jamais revenir une entrée.
- La valeur reste, quel que soit son type, ainsi que l'inactivité propre à l'entrée.
- Les écouteurs ne reçoivent pas d'événement, puis `EXPIRED` quand l'entrée expire. Le stockage externe n'est pas
  écrit et `MapStats` ne compte pas d'écriture. Une clé que seul le stockage contient est d'abord chargée, comme par `get`.
- Les near caches retirent leur copie quand l'entrée expire plus tôt. Avec `invalidateOnChange(false)`, une copie peut
  survivre à la nouvelle limite jusqu'à la fin de la sienne.
- Pour les copies, le journal et les conflits entre copies, c'est une écriture comme une autre. L'appelant n'envoie pas la
  valeur, mais le primaire l'envoie aux copies de secours et l'écrit dans le journal d'une map persistante.
- Après une `UnknownOutcomeException`, rappelez : la durée de vie compte alors à partir du second appel.

**Copies et redémarrages.** Les copies de secours, le journal et les fichiers de sauvegarde gardent les deux limites avec
l'entrée. La durée de vie continue de courir pendant un arrêt. L'inactivité repart du redémarrage, comme après une reprise.

**Mémoire.** Une entrée sans aucune limite ne coûte rien de plus. Avec une ou deux limites, c'est le coût d'une
entrée avec durée de vie : environ 32 octets sur le tas, et rien de plus hors du tas.

### Durée de vie dans une map répliquée

Une [map répliquée](../REFERENCE.fr.md#structures-distribuées) accepte aussi une durée de vie par entrée. Elle n'a
pas de `MapConfig` : sans durée, une entrée n'expire jamais.

```java
ReplicatedMap<String, Rate> rates = legio.memberReplicatedMap("rates");
rates.put("EUR/USD", rate, Duration.ofSeconds(30));     // disparaît de chaque membre dans 30 s
rates.put("EUR/USD", newer, Duration.ofSeconds(30));    // nouvelle échéance, 30 s après cette écriture
rates.put("EUR/USD", fixed);                            // plus d'échéance
rates.putChecked("EUR/GBP", other, Rate.class, Duration.ofMinutes(5));
```

| Durée | Effet |
|---|---|
| `Duration.ZERO` | L'entrée n'expire jamais, comme avec `put(k, v)` |
| Moins d'une milliseconde | Compte pour une milliseconde |
| Négative | `IllegalArgumentException`, rien n'est écrit |

- **Échéance.** La date de l'écriture plus la durée, fixée par le membre qui écrit. L'entrée la porte vers
  chaque membre : celui qui arrive ou se reconnecte applique ce qui reste de la durée de vie, jamais une nouvelle.
- **Réécriture.** La dernière écriture décide de la valeur et de l'échéance. Toute écriture sans durée rend
  l'entrée permanente : `put(k, v)`, mais aussi `replace`, `compute`, `merge` ou `Entry.setValue`.
- **Horloges.** Chaque membre compare l'échéance à sa propre horloge. Si deux horloges ont une seconde d'écart, l'entrée
  disparaît à une seconde d'écart. Gardez les horloges synchronisées (NTP), bien en deçà du plus petit TTL utilisé : une
  réécriture faite après l'expiration sur un membre dont le retard dépasse le TTL pourrait perdre.
- **Expiration et réécriture concurrente.** Une expiration n'est pas une écriture : elle n'efface jamais une écriture
  plus récente, de quelque côté d'une coupure qu'elle ait été faite. Une valeur expirée ne revient jamais, même depuis un
  membre coupé longtemps ou arrêté avec d'anciennes données.
- **Notification.** Un [écouteur](#écouter-une-map-répliquée) reçoit `EXPIRED` sur chaque membre, une fois.
- **Mémoire.** Une entrée expirée est invisible tout de suite pour toutes les lectures. En une seconde environ, une purge qui ne regarde
  que les entrées échues libère sa valeur. Une petite marque reste 11 minutes, puis plus rien ne subsiste de la clé. Si la
  clé a porté une valeur sans TTL, la marque reste, comme après une suppression : un membre encore coupé pourrait sinon ramener cette valeur.
- **Longues coupures.** Si les deux côtés d'une coupure de plus de 10 minutes écrivent la même clé, l'un sans TTL et l'autre, plus tard,
  avec un TTL expiré depuis, la valeur sans TTL peut apparaître au rétablissement.
- **Accès distant.** Le TTL n'est disponible que sur un membre, en Java. Les routes HTTP `/replicated` ignorent `?ttl=`, et la
  vue `replicatedMap` de Nuntius n'a pas d'écriture avec durée. Toutes deux voient une entrée disparaître à son échéance, et
  leur `put` la rend permanente.

## Écritures vérifiées par type

Une map partagée par plusieurs applications ou langages peut contenir, pour une même clé, une
valeur d'un autre type que celui que l'appelant manipule. `putChecked`, `replaceChecked` et
`removeChecked` n'écrivent que si la valeur en place est du type donné :

```java
LegioMap<String, String> labels = legio.memberMap("labels");
labels.putChecked("k", "texte", String.class);                       // ClassCastException si "k" vaut 42
labels.putChecked("k", "texte", String.class, Duration.ofMinutes(5)); // avec TTL, jamais null
labels.replaceChecked("k", "autre", String.class);                   // null si la clé est absente
labels.removeChecked("k", String.class);
```

- **Atomicité.** La valeur est lue sur le primaire (jamais dans le [near cache](#near-cache)),
  vérifiée dans la JVM, puis l'écriture n'est appliquée que si l'entrée contient encore exactement
  les octets vérifiés. Si une autre écriture passe entre les deux, la nouvelle valeur est vérifiée à
  son tour, au plus 100 fois ; au-delà, `LegioException` et rien n'est écrit.
- **Refus.** `ClassCastException`, sans rien écrire, quand la valeur en place est d'un autre type
  ou ne peut pas être lue dans cette JVM (classe absente, sérialisation Java désactivée).
- **Coût.** Un aller-retour de plus qu'un `put` pour modifier une valeur existante.
- `ReplicatedMap` a `putChecked`, avec ou sans TTL, et `removeChecked`, vérifiés sur la copie locale.

Les routes texte du serveur (`/maps`, `/map-ops`, `/replicated`) et les consoles s'en servent avec
`String.class` (voir [`legio-server`](../../legio-server/README.fr.md)).

## Map devant une base de données

Une map peut être adossée à un stockage externe (base de données, service) par deux interfaces de
`io.fginc.legio.spi`, sans dépendance : `MapLoader<K, V>` (`load`, `loadAll`, `loadAllKeys`) pour lire
ce que la map n'a pas, et `MapStore<K, V>` (`store`, `delete`, `storeAll`, `deleteAll`) pour y
renvoyer les écritures. La démo `mapstore` en donne une implémentation JDBC (`JdbcMapStore`) sur H2.

```java
LegioConfig config = LegioConfig.builder()
        .map("accounts", MapConfig.builder()
                .store(MapStoreConfig.builder(new AccountsTable(dataSource)).build())   // write-through
                .build())
        .map("visits", MapConfig.builder()
                .store(MapStoreConfig.builder(new VisitsTable(dataSource))
                        .writeDelay(Duration.ofSeconds(2))                              // write-behind
                        .writeBatchSize(500)
                        .build())
                .build())
        .build();
accounts.get("alice");      // absente de la mémoire : chargée depuis la table sur son primaire
accounts.loadAll();         // charge toutes les clés de loadAllKeys(), par lots, sur leurs primaires
```

| Réglage (`MapStoreConfig`) | Défaut | Rôle |
|---|---|---|
| `builder(impl)` | — | Un `MapLoader` (lecture seule) ou un `MapStore` (écritures aussi), présent sur chaque membre de données |
| `writeDelay` | `0` | `0` : écriture immédiate (write-through) ; positif : écriture différée (write-behind) d'au moins ce délai |
| `writeBatchSize` | `500` | Entrées au plus par appel `storeAll` / `deleteAll` en écriture différée |

- **Où.** Le stockage est appelé par le **primaire** de la clé, jamais par la JVM qui appelle : sa
  classe doit être sur chaque membre de données, avec la même configuration. Il reçoit les clés et
  valeurs de l'application (une clé d'affinité telle quelle).
- **Lecture à la demande (read-through).** Une opération qui ne trouve pas de valeur vivante en
  mémoire (jamais lue, supprimée, expirée, évincée) et qui a besoin de la valeur courante (toutes
  sauf `set`, `putTransient` et `evict`) appelle `load` hors du verrou de partition, puis garde la valeur comme une entrée
  (TTL de la map), copiée aux sauvegardes, sans événement et sans la réécrire dans le stockage. Si
  la mémoire a changé pendant le chargement, il recommence. Une absence n'est pas retenue : relire
  une clé inexistante rappelle `load`. Un lot (`executeOnKeys`, `loadAll`) charge ses clés
  manquantes d'un seul `loadAll` par partition. Un échec du chargement fait échouer l'opération.
  Si la clé et la valeur chargée dépassent ensemble la limite de taille d'une entrée, la map
  refuse le chargement et ne conserve pas cette valeur.
- **Écriture immédiate (write-through, `writeDelay` à 0).** Le primaire appelle `store` ou `delete`
  sous le verrou de partition, après avoir vérifié la taille de l'entrée et avant tout changement en
  mémoire. Une entrée trop grande est donc refusée sans modifier le stockage externe. Si
  le stockage lève une exception, la map ne change pas, aucun événement ne part, l'appel échoue
  avec le message du stockage et n'est pas rejoué. Une écriture acquittée a donc atteint le
  stockage. Toute opération de la partition attend l’appel. Gardez un stockage rapide ou
  choisissez l’écriture différée.

    **Une écriture refusée faute de place peut déjà être en base.** Si `store` réussit puis que le
    primaire ne peut pas conserver la nouvelle entrée en mémoire, l’appel échoue et la base conserve
    la valeur écrite. Une panne après `store` peut aussi laisser la base en avance. Une fois la place
    disponible, une lecture qui ne trouve pas la clé en mémoire peut charger cette valeur. Vérifiez
    donc la base avant de réessayer une opération qui dépend de la valeur précédente.

- **Écriture différée (write-behind).** L'écriture se termine en mémoire tout de suite et la clé
  entre dans la file de sa partition avec sa nouvelle valeur ; une écriture suivante de la même
  clé remplace la valeur en attente et garde sa place (regroupement). Chaque membre stocke les clés
  dont il est primaire au moins `writeDelay` après leur première écriture en attente, les plus
  anciennes d'abord, par lots de `writeBatchSize`. Un lot en échec reste en file et repart après
  `writeDelay`, doublé à chaque échec jusqu'à une minute. Une clé ayant une écriture en attente
  n'est jamais chargée : sa valeur en attente est la valeur courante.
- **Une écriture différée refusée.** Le primaire met d'abord l'écriture en file, puis garde la valeur
  dans la map. Si l'une des deux manque de place ou si son disque échoue, l'appel échoue et rien n'a changé : la
  valeur n'est pas lisible, aucun événement n'est envoyé et le stockage ne la reçoit pas. Un disque qui échoue
  entre les deux peut laisser l'écriture dans la file seule : l'appel lève alors une `UnknownOutcomeException`, et
  le stockage peut recevoir la valeur. Relisez la clé avant de réessayer.
- **Garanties de l'écriture différée.** La file est une map ordinaire,
  `__legio.mapstore/<map>`, de mêmes clés : elle est écrite sous le même verrou que la valeur,
  copiée aux sauvegardes avec chaque écriture, déplacée par les migrations et comparée par
  l'anti-entropie. Une écriture en attente survit donc à ce qui fait survivre la valeur elle-même
  (panne du primaire, départ, rééquilibrage). **Au moins une fois** (un lot rejoué, ou réécrit par
  un nouveau primaire après une panne, peut arriver deux fois : `store` doit être un upsert,
  `delete` d'une clé absente sans effet) et **dans l'ordre par clé** ; le stockage finit avec la
  dernière valeur de chaque clé. Un arrêt propre attend la fin d'un lot en cours (au plus
  `operationTimeout`) puis stocke toute la file de ses partitions. Un lot qui aboutit après que sa
  partition a changé de primaire (rééquilibrage) a pu arriver après la valeur plus récente écrite
  par le nouveau primaire : le membre demande alors au primaire du moment de remettre en file la
  valeur courante de ces clés, que le stockage reçoit de nouveau. Cela n'y écrit jamais une valeur posée
  par `putTransient` et n'en supprime jamais une clé seulement évincée, expirée ou vidée par `clear()`. Une map
  protégée par `minClusterSize` garde sa file sur un membre sans quorum ([protection split
  brain](cluster.fr.md#protection-split-brain)). Chaque membre tient en mémoire, par partition servie, l'ordre
  des échéances de la file : un passage (toutes les 100 ms) ne lit que les clés dues, pas les
  marqueurs des clés déjà stockées. Limites :
  un appel encore en cours sur un membre **tombé** peut arriver après la nouvelle écriture du
  primaire suivant ; la console montre la file (`__legio.mapstore/<map>`, une entrée par clé en
  attente).
- **Expiration, éviction, `clear()`** ne retirent que la mémoire, jamais du stockage ; un accès
  suivant recharge la clé.
- **Traitements, écouteurs.** Un traitement (`executeOnKey`) voit la valeur chargée et son écriture
  part au stockage comme un `put`. Les écouteurs reçoivent les écritures, pas les chargements.
- **Map chiffrée.** Les membres n'ont pas les clés de chiffrement : le stockage reçoit les octets
  stockés, `byte[]` pour la clé (HMAC, ou clé sérialisée si les clés restent en clair) et `byte[]`
  pour la valeur scellée, et doit rendre exactement ces octets. La base ne voit jamais de clair.
  Mettez `encrypted(true)` dans la `MapConfig` de cette map sur chaque membre de données.

### Agir sur la mémoire ou sur le stockage seulement

```java
LegioMap<String, Long> visits = legio.map("visits", Codec.TEXT, Codec.LONG);

visits.put("home", 42L);                      // en mémoire, en file pour la base
visits.evict("home");                         // hors de la mémoire ; l'écriture en file est gardée
visits.get("home");                           // 42
visits.putTransient("today", 7L);             // en mémoire seulement : la base ne la voit jamais
visits.flush();                               // la base a maintenant toute écriture confirmée jusqu'ici
visits.loadAll(Set.of("home", "news"), true); // relit ces clés après un changement dans la base
```

| Opération | Mémoire | Stockage | Événement | Sans stockage |
|---|---|---|---|---|
| `evict(key)` | retire l'entrée, `true` si elle y était | rien | `EVICTED` | la valeur est perdue |
| `evictAll()` | retire toutes les entrées | rien | un `EVICTED` par entrée | les valeurs sont perdues |
| `putTransient(key, value)`, avec ou sans durée de vie | écrit la valeur | ni lu ni écrit | `ADDED` ou `UPDATED` | un `put` |
| `flush()` | rien | reçoit les écritures encore en file | aucun | revient aussitôt |
| `loadAll(keys, false)` | ajoute les clés absentes | lu | aucun | échoue |
| `loadAll(keys, true)` | ajoute les clés absentes, remplace les autres | lu | `UPDATED` pour une valeur différente | échoue |

`evict`, `evictAll` et `putTransient` valent aussi pour les sauvegardes, les near caches et le journal sur disque
d'une map persistante. `memberMap` les offre aussi, avec `putTransientChecked`.

- **Une écriture en file n'est jamais perdue.** `evict`, `evictAll` et `putTransient` laissent la file telle quelle. Après
  une éviction, une lecture donne la valeur en file, et non celle du stockage, plus ancienne. Une clé supprimée
  mais pas encore effacée du stockage reste absente.
- **`evictAll` ou `clear`.** Les deux ne vident que la mémoire. `evictAll` agit entrée par entrée sur les primaires : un
  événement et une éviction comptée pour chacune. `clear` est plus rapide et n'émet pas d'événement. Une entrée écrite
  pendant l'appel peut rester.
- **Une valeur transitoire** est copiée, persistée et expire comme une autre. Une écriture ordinaire de la clé est
  stockée comme d'habitude, y compris la valeur qu'un traitement calcule à partir d'elle. `setTtl` la garde hors
  du stockage. Une fois évincée ou expirée, une lecture charge la valeur du stockage. Si un [résolveur de
  conflits](cluster.fr.md#conflits-entre-copies) fusionne deux copies dont la plus récente est transitoire, la valeur fusionnée n'est pas stockée.
- **Ce que garantit `flush`.** À son retour, le stockage a accepté chaque écriture qu'un membre ou un client a vue
  réussir avant l'appel, ou une valeur plus récente de la même clé. Une écriture faite pendant l'appel peut encore
  attendre. Les membres stockent en même temps, chacun les partitions dont il est primaire, par lots de
  `writeBatchSize`, sans attendre `writeDelay`. Si un primaire part pendant ce temps, le suivant continue avec la
  copie de la file. En écriture immédiate rien n'attend, et l'appel revient aussitôt.
- **Quand `flush` échoue.** Il lève une `LegioException` si le stockage refuse un lot, ou si des partitions ne
  confirment rien pendant `operationTimeout` : stockage muet, membre sans quorum. Une partie des écritures peut
  être stockée. Les autres restent en file et repartent comme d'habitude. Rappeler `flush` est sans risque.
- **Combien de temps dure `flush`.** Le temps que prend le stockage : tant qu'il avance, il n'a pas d'autre limite. Donnez
  un délai maximal aux appels de votre `MapStore`. Pour les partitions du membre appelant, ils s'exécutent sur
  le thread appelant.
- **Limite de `flush`.** Si un primaire change, un appel que l'ancien primaire a encore en cours peut aboutir après le
  retour de `flush` et remettre une valeur plus ancienne pour ses clés. Le nouveau primaire stocke alors de nouveau sa
  valeur courante. Il ne le peut pas pour une entrée déjà stockée, puis évincée ou expirée : l'ancienne valeur reste.
- **`loadAll(clés, replaceExisting)`** ne remplace jamais une valeur écrite pendant la lecture du stockage, ni une valeur
  encore en file : elles sont plus récentes. Une clé que le stockage n'a pas garde sa valeur en mémoire. Une valeur égale à
  celle en mémoire ne change rien, pas même sa durée de vie. L'appel répond combien de ces clés la map détient à la
  fin. Un échec peut laisser une partie des clés chargée. `loadAll()` charge toujours les clés absentes de `loadAllKeys()`.
- **Tailles.** Le contrat commun accepte 64 clés par `loadAll` ; `memberMap` n'a pas de limite.
- **Droits d'un client.** `evict`, `putTransient` et `loadAll` demandent le droit d'écrire dans la map. `evictAll` et
  `flush` demandent l'opérateur, comme `clear`. Le serveur répond à un `flush` en échec par un HTTP 503 et n'écrit la
  cause que dans son journal.

## Maps persistantes

Pour un membre embarqué, ajoutez [`io.fginc.legio:legio-persistence`](../../legio-persistence/README.fr.md)
sur chaque membre de données. Le serveur et la console l’incluent déjà.

Sur un système de fichiers POSIX, Legio crée les nouveaux répertoires de stockage avec les droits
`0700` et leurs fichiers avec les droits `0600`, sous réserve des restrictions du système.
Cela couvre les journaux et instantanés des maps et de Raft, les blocs et les sauvegardes, les
fichiers de shuffle des datasets qui débordent sur disque, et l'identité du nœud (`node.id`, son
verrou et leur dossier). Les fichiers que vous demandez d'écrire (`FileStreamSink`, sinks CSV et
Parquet, téléchargements) gardent les droits habituels, selon l'umask.
Les chemins existants gardent leurs permissions. Lors d’une mise à jour, vérifiez leurs droits
et utilisez le même compte pour accéder aux données ou transférez-en la propriété.

Une map persistante survit à l'arrêt de ses nœuds, même brutal (`kill -9`, coupure de courant). Le
choix se fait map par map, sur chaque membre de données :

```java
LegioConfig.builder()
        .persistentMaps("orders", "audit-*")                    // LEGIO_PERSISTENT_MAPS
        .persistenceSync(LegioConfig.PersistenceSync.ALWAYS)    // LEGIO_PERSISTENCE_SYNC
        .mapConfig("invoices", MapConfig.builder().persistent(true).build())
        .build();
```

Chaque membre de données écrit les copies qu'il détient (primaires et secours) dans
`<data dir>/maps` : un journal par partition, où chaque changement est ajouté (avec une somme de
contrôle CRC32C) avant d'être appliqué en mémoire, puis un instantané de la partition quand le
journal dépasse `persistenceLogBytes` ; l'instantané remplace les journaux qu'il couvre. Si un
instantané ne peut pas être écrit (disque plein), le suivant de la partition attend 1 s, puis deux
fois plus après chaque échec, jusqu'à 1 min. Au
démarrage, le nœud relit instantanés et journaux avant de rejoindre le cluster.

- **Garanties selon `persistenceSync`.** `always` : une écriture confirmée est sur le disque de
  chacune de ses copies ; une coupure de courant n'en perd aucune. Les écritures d'une partition qui
  arrivent pendant un `fsync` partagent le suivant : le débit augmente avec le nombre d'écrivains. La
  lecture d'une entrée (`get`, `getAll`, `containsKey`, la réponse d'une écriture conditionnelle) attend
  le `fsync` de son dernier changement : elle ne montre jamais une valeur qu'une coupure de courant du
  primaire pourrait reprendre. Ce qui parcourt une map entière (`values`, pages, requêtes, `size`) et les
  écouteurs n'attendent pas : ils peuvent montrer une écriture quelques millisecondes avant qu'elle soit
  sur le disque. `interval` (défaut) : le système
  reçoit l'écriture aussitôt, sauf pendant le `fsync` périodique du journal de sa partition, où
  elle attend en mémoire pour ne pas bloquer l'écrivain et part dès la fin du `fsync` ; un
  `kill -9` ne perd donc que les écritures faites pendant ce `fsync` (quelques millisecondes). Une
  coupure de courant peut perdre les écritures des derniers `persistenceSyncInterval` (100 ms) plus
  la durée d'un `fsync`. `none` : seul le système décide ; une coupure de courant peut tout perdre
  depuis le dernier instantané, jamais l'instantané lui-même (il est synchronisé avant que ses
  journaux soient supprimés).
- **Disque en panne.** Si un `fsync` échoue, le membre ne fait plus confiance à ses journaux : il
  refuse toute écriture des maps persistantes (erreur `Refused` qui cite la cause) jusqu'à son
  redémarrage, et le journalise en `ERROR`. Les lectures continuent. Une écriture refusée ainsi
  ne revient pas au redémarrage. En `always`, les écritures qui attendaient le `fsync` en échec ne sont
  pas confirmées : chaque appelant reçoit une `UnknownOutcomeException`, ou l'échec partiel de son
  `putAll`. Elles restent dans la mémoire du membre, qui refuse de lire ces entrées une à une jusqu'à
  son redémarrage ; une liste ou un écouteur peut les montrer. Le bilan de redondance porte sur des partitions entières.
  Tant que le membre refuse ces écritures, ses copies ne comptent plus comme actives
  dans `clusterInfo()`, même si le disque a retrouvé de la place. Les partitions concernées
  maintiennent le cluster en `AT_RISK`. La première erreur de synchronisation conserve sa
  trace. Si les refus continuent, le journal émet au plus un rappel par minute.
  Vérifiez le disque, redémarrez le membre concerné et attendez le retour à `SAFE`
  avant d’arrêter le suivant.
- **Fin de journal coupée, octets abîmés.** Un enregistrement coupé à la fin d'un journal (coupure
  pendant l'écriture) est ignoré. Un enregistrement abîmé ailleurs arrête la relecture de sa
  partition à cet endroit. Le membre signale les partitions touchées. Le stockage tente de
  déplacer le journal endommagé et les suivants dans `maps/corrupt/`. Si le déplacement échoue,
  il tente de supprimer le fichier. Consultez les avertissements pour connaître le chemin de
  chaque fichier déplacé, les suppressions réussies et les échecs des deux opérations.
  Si le nettoyage reste impossible, le démarrage peut échouer. Après la reprise, les autres
  copies disponibles complètent les données au rattrapage.
- **Redémarrage d'un nœud.** Le membre enregistre sur disque son premier signe de vie avant
  de servir des écritures, même si le processus s'arrête avant la première mise à jour périodique.
  Au redémarrage, il retrouve ses copies et rattrape les autres membres (la dernière
  écriture gagne). Si le cluster a tourné sans lui plus longtemps que `tombstoneTtl` (10 min par
  défaut), il ne sert plus ses copies : les
  suppressions faites pendant son absence pourraient être oubliées des autres, et ses entrées
  reviendraient. Il les supprime si les autres membres les détiennent à coup sûr, sinon il les
  [met de côté](#copies-mises-de-côté). Tant qu'il n'a pas décidé, il ne donne ni ne reçoit aucune copie. `clear()` d'une
  map persistante laisse une marque de suppression par entrée, comme `remove` : un membre absent
  pendant le `clear()` et revenu dans le délai ne fait pas revenir les entrées.
- **Arrêt de tout le cluster.** Chaque membre note sur disque les membres de données avec qui il
  tourne (sa « ligne de base » ; un membre mort y reste une minute, un départ propre en sort tout
  de suite). Au redémarrage, quelle que soit la durée de l'arrêt, il attend ces membres sans
  occuper de partition : tant qu'aucun n'est revenu, aucune map n'est servie, et les maps
  persistantes ne le sont qu'une fois tous revenus. Chaque copie tire alors celles de tous les
  membres, propriétaires ou non, avant la première lecture : quand tous reviennent dans le délai
  `persistenceRecoveryTimeout`, une lecture ne rend jamais une version
  plus ancienne qu'une écriture confirmée, même si le premier membre revenu est celui qui s'était
  arrêté le premier. Un membre dont les données ont plus de `tombstoneTtl` de retard sur le plus
  récent des autres les [met de côté](#copies-mises-de-côté), que ceux-ci attendent encore ou soient déjà prêts à servir. Pendant `tombstoneTtl` après la reprise, les marques de suppression
  des maps persistantes ne sont pas purgées, le temps que toutes les copies se rejoignent.
- **Machine remplacée.** Après un arrêt de tout le cluster, un membre au répertoire de données vide
  peut démarrer avec les autres. Donnez-lui le même `nodeId` que l'ancien, sinon les autres attendent
  l'ancien jusqu'à `persistenceRecoveryTimeout`. Il cesse de servir les maps persistantes dès qu'il
  voit un membre qui relit ses données, puis en reçoit les copies. Démarré seul, il ne peut pas savoir
  que d'autres ont des données : il sert des maps vides. N'ouvrez donc pas l'application tant que les
  autres ne sont pas là, et démarrez-les dans les cinq minutes. Les horloges des machines doivent être
  à l'heure.
- **Membres absents.** Après `persistenceRecoveryTimeout` (5 min, `LEGIO_PERSISTENCE_RECOVERY_TIMEOUT_MS`),
  les présents servent sans les absents. Les partitions dont toutes les copies étaient sur des
  absents, ou sur des machines revenues avec un disque vide, sont perdues. Tous les membres les
  refusent alors : leurs opérations échouent avec un message qui nomme ceux qui les détenaient. Le
  refus survit au redémarrage des membres. Il cesse seul dès qu'un de ces détenteurs revient avec son
  disque : il garde ses copies, même anciennes, et les autres les reprennent avant de servir ces
  partitions. Sinon un opérateur accepte la perte, sur n'importe quel membre qui garde des maps
  persistantes : `legio.acceptDataLoss()` ou `POST /cluster/persistence/accept-loss` ; elles
  repartent vides. Une sauvegarde est refusée tant qu'il reste des partitions perdues. `legio.persistence()` et `GET /cluster/persistence` donnent l'étape (`RECOVERING`,
  `WAITING`, `SERVING`), les membres attendus, les partitions perdues et l'échéance.
- **Dernier membre arrêté.** Démarrez-le en premier, ou dans le délai `persistenceRecoveryTimeout` après les autres. Il a
  pu confirmer seul des écritures. Sans lui, les autres servent des valeurs plus anciennes et ne savent pas que
  des écritures manquent : aucune partition n'est perdue, puisque chacune a une copie. S'il revient alors qu'ils
  servent depuis moins de `tombstoneTtl`, ses écritures sont fusionnées. Au-delà, ses copies sont [mises de côté](#copies-mises-de-côté).
- **Sauvegarde et restauration.** En mode embarqué, ajoutez [`legio-backup`](../../legio-backup/README.fr.md)
  au membre qui lance l’opération. Le serveur et la console l’incluent déjà.
  `legio.backupMaps(dir)` écrit une copie cohérente de toutes les
  maps persistantes du cluster dans un dossier neuf ou vide du membre qui l'appelle : le cluster
  passe `PASSIVE` le temps de la copie (les écritures sont refusées), puis revient à son état ; la
  sauvegarde contient toutes les écritures confirmées avant elle et aucune après. Si le membre qui
  sauvegarde meurt, quitte le cluster ou redémarre pendant la copie, les autres membres remettent
  le cluster dans son état d'avant. Une seule sauvegarde à la fois : une seconde, lancée depuis un
  autre membre, est refusée. Les files d'écriture différée (`MapStore` en write-behind) ne sont ni
  sauvegardées ni restaurées : une écriture encore en attente au moment de la sauvegarde est dans
  la map sauvegardée, mais une restauration ne la renvoie pas à la base externe. Un fichier par
  partition (enregistrements vérifiés par CRC32C), puis un manifeste écrit en dernier.
  Si un primaire est encore en cours de synchronisation ou que sa copie est incomplète,
  la sauvegarde échoue sans publier de manifeste. Attendez la fin de la migration et recommencez
  dans un dossier vide.
  La restauration contrôle tous les fichiers avant la première écriture. Gardez le dossier intact
  pendant les deux lectures. Une panne pendant la seconde lecture ou l'envoi peut laisser des
  données partiellement restaurées. Le message indique les partitions confirmées et celles qui ont
  pu être appliquées. Après correction de la cause, relancez la restauration.
  `legio.restoreMaps(dir)` fusionne la sauvegarde dans un cluster de même nombre de partitions,
  comme une migration : dans un cluster vide, les maps redeviennent ce que la sauvegarde contient ;
  dans un cluster qui tourne, une entrée écrite depuis garde sa version plus récente, et une entrée
  supprimée depuis (`remove`, `clear()`) reste supprimée tant que sa marque de suppression est
  gardée, soit `tombstoneTtl`. Au-delà, la marque est purgée et la restauration ramène la version
  de la sauvegarde. Pour retrouver exactement une sauvegarde, restaurez dans un cluster neuf.
  Avant toute écriture, la restauration vérifie que chaque map du manifeste est persistante sur
  la cible. Une seule map incompatible fait échouer toute la restauration. Pour importer
  volontairement ces maps en mémoire seule, utilisez en Java
  `legio.restoreMaps(dir, RestoreMode.ALLOW_VOLATILE_MAPS)`. Ces maps seront perdues après un
  redémarrage complet et exclues de la prochaine sauvegarde.
  Pour inclure les définitions SQL dans [l’archive](../../legio-backup/README.fr.md#catalogue-sql),
  activez `--jdbc-persistent-catalog` et la persistance de chaque table gérée avec `--persistent-maps` sur les deux clusters.
  Le fournisseur SQL vérifie les définitions avant la fusion et publie le catalogue après confirmation des données.
  Les accès et les identifiants JDBC restent propres à la cible.
  Par nom, sous `LEGIO_BACKUP_DIR` : `legio.backupMaps("nightly")`, `POST
  /cluster/persistence/backup?name=nightly` (nom par défaut `backup-<heure UTC>`), `POST
  /cluster/persistence/restore?name=nightly`, `legio backup nightly`, `legio restore nightly` ;
  dans la console, `backup <dossier>` et `restore <dossier>`. Une map chiffrée est sauvegardée
  scellée : la restaurer demande les mêmes clés.
- **Suivi.** `GET /cluster/persistence` et la commande `persistence` de la console donnent aussi le
  journal du membre : octets de journal et d'instantanés, `fsync` (nombre, durée totale et plus
  longue), instantanés écrits et date du dernier, entrées relues au démarrage et durée. `/metrics`
  les expose en `legio_persistence_*` (`phase`, `lost_partitions`, `log_bytes`, `snapshot_bytes`,
  `syncs_total`, `sync_seconds_total`, `sync_max_seconds`, `snapshots_total`,
  `last_snapshot_timestamp_seconds`, `recovery_seconds`).
- **Règles de conflit.** Les copies se rejoignent par les mêmes fusions que les migrations : une map
  qui a son [`ConflictResolver`](cluster.fr.md#conflits-entre-copies) le voit appelé sur les versions concurrentes.
- **Expiration, éviction.** Une entrée garde son heure d'expiration absolue ; `maxIdle` repart du
  redémarrage (les lectures ne sont pas journalisées). Le journal local enregistre les expirations
  et les évictions. Le membre qui a enregistré une éviction écarte la clé à la relecture du journal.
  Une autre copie qui a manqué l’éviction peut encore la réintroduire après une coupure réseau.
- **Index, écouteurs, near cache.** Les index sont reconstruits à la première requête ; la relecture
  ne déclenche aucun écouteur.
- **Map devant une base, map chiffrée.** La file d'écriture différée d'une map persistante
  (`__legio.mapstore/<map>`) est persistante avec elle. Une map chiffrée est écrite scellée : le
  disque ne voit jamais de clair.
- **Maps internes.** Les motifs ne désignent jamais les maps `__legio.*` ; les métadonnées des
  fichiers restent donc en mémoire.

### Copies mises de côté

Un membre qui revient trop tard ne sert plus les copies de son disque. Deux règles décident de leur sort.

- **Rien de supprimé ne revient tout seul.** Le membre repart des copies des autres.
- **Une écriture confirmée n'est pas détruite faute de preuve.** Le membre ne supprime ses copies que si, pour
  chaque partition, un membre avec lequel il tournait encore en détient une et sert sans interruption depuis. C'est
  le cas d'une seule machine arrêtée un moment dans un cluster qui continue.

Dans tous les autres cas, le membre déplace ses copies dans `<data dir>/maps/set-aside/<heure UTC>/`. Exemples : il était le
dernier vivant avant un arrêt complet, les membres qui servent ont redémarré depuis, tous les détenteurs d'une partition
étaient arrêtés, `backupCount` vaut 0, ou une coupure réseau l'a isolé plus d'une minute avant sa mort. Il écrit dans son journal une `ERROR` qui donne
le répertoire, puis un avertissement à chaque démarrage tant que le répertoire existe.

Legio ne supprime jamais ce répertoire et ne le relit jamais. Il occupe autant de place que les copies : prévoyez-la
sur le volume. Si le disque refuse de le créer, le membre ne démarre pas et ne supprime rien. Pour vérifier
les écritures et les fusionner dans le cluster, suivez le
[guide de reprise](../guides/persistence.fr.md#récupérer-des-copies-mises-de-côté). Supprimez ensuite le répertoire.

Un cas n'est pas couvert : un membre isolé par le réseau depuis moins d'une minute quand il meurt. Ses copies sont
supprimées s'il revient après `tombstoneTtl`, avec les écritures qu'il a confirmées seul pendant cette minute.

### Débits d'écriture

Mesures sur un Apple M4 Pro (3 nœuds dans une JVM, une copie de secours, valeurs de 100 octets) :

| `persistenceSync` | 1 client | 16 clients |
|---|---|---|
| map non persistante | 7 200 écritures/s | 70 700/s |
| `none` | 6 000/s | 62 700/s |
| `interval` | 1 000/s, p99 18 ms | 50 700/s, p99 0,5 ms |
| `always` | 92/s, p50 9 ms | 275/s, p50 51 ms |

Sur macOS, `fsync` vide aussi le cache du disque (`F_FULLFSYNC`, 4 à 12 ms) et bloque les écritures
du même fichier pendant ce temps. En `interval`, les écritures d'une partition dont le journal est
en cours de `fsync` attendent donc en mémoire au lieu de bloquer (la ligne `interval` du tableau
date d'avant) : au niveau du journal seul (un membre, 271 partitions, valeurs de 100 octets,
machine partagée chargée), `interval` passe de 2 900 à 8 900 écritures/s à 31 000 à 36 000 pour un
client, et de 36 000 à 57 000 à 126 000 à 345 000 pour 16, autant ou plus que `none`. Relecture au démarrage : un million d'entrées (154 Mo) en 1 s.

## Stockage hors tas

Le module [`legio-offheap`](../../legio-offheap/README.fr.md) (API Foreign Function & Memory)
garde les entrées des maps choisies en mémoire native : le ramasse-miettes ne les voit plus, et un
membre tient des gigaoctets d’entrées avec un petit tas. Ajoutez le module (`io.fginc.legio:legio-offheap`,
déjà dans `legio-server` et son image), puis nommez les maps, map par map :

```java
LegioConfig.builder()
        .map("sessions", MapConfig.builder()
                .storage(MapConfig.Storage.OFF_HEAP)       // hors tas
                .maxSize(5_000_000)                        // évince à la limite au lieu de refuser
                .build())
        .offHeapMaps("cache-*")                            // LEGIO_OFFHEAP_MAPS
        .offHeapMaxBytes(4L << 30)                         // LEGIO_OFFHEAP_MAX_BYTES : 4 Gio par membre
        .build();
```

Les autres maps restent dans le tas. Le cœur trouve le store par `ServiceLoader` ; sans le module, un
nœud à qui l’on demande des maps hors tas refuse de démarrer en disant ce qui manque.
Donnez le même réglage à tous les membres de données. Les lectures copient la valeur dans le tas,
comme d’habitude ; ce qui n’a besoin que des clés (`size()`, `localKeySet()`, `clear()`) ne copie aucune valeur. Une map hors tas peut aussi être [persistante](#maps-persistantes).

**Limite.** `LEGIO_OFFHEAP_MAX_BYTES` borne la mémoire native de ces maps sur un membre (copies
primaires et de secours). **Par défaut il n’y a pas de limite** : cette mémoire n’est pas dans le tas,
`-Xmx` ne la borne pas, et seule la mémoire de la machine ou du conteneur l’arrête (le processus est
alors tué). Réglez-la, et laissez-lui la place à côté du tas (dans Kubernetes, voir
`offHeap.maxBytes` du [chart](../../charts/legio/README.fr.md#maps-hors-tas)). Passé 7/8 de la limite, chaque
écriture dans une map qui a un `maxSize` évince deux entrées de sa partition ; à la limite, elle
évince dans sa partition jusqu’à trouver la place. Une map sans `maxSize` refuse alors l’écriture
(`LegioException` : « Off-heap store full … give *map* a maxSize … or raise LEGIO_OFFHEAP_MAX_BYTES ») ;
un retrait passe toujours. `ClusterInfo` (table `OFF-HEAP`), `/info`, la console web (carte « Hors tas »)
et les métriques `legio_offheap_used_bytes`, `legio_offheap_reserved_bytes`, `legio_offheap_max_bytes`
montrent la mémoire de chaque membre. Démo : `./gradlew :legio-examples:run -Pdemo=offheap`.

**Persistance et refus.** Quand une map hors tas est persistante, le membre réserve la place
avant de journaliser la nouvelle valeur. Une tentative refusée faute de place n’est donc pas
rejouée au redémarrage. Si le membre doit évincer une entrée avant de réessayer, l’éviction est
journalisée avant la nouvelle valeur. Le [MapStore en écriture directe](#map-devant-une-base-de-données)
écrit toujours dans la base avant le stockage local.

**Reprise d’un ancien journal.** Les versions qui journalisaient avant de réserver la mémoire
ont pu enregistrer une valeur refusée sans la distinguer d’une écriture acceptée. La mise à jour
ne peut pas identifier ces enregistrements a posteriori. Si un membre a refusé une écriture hors
tas sur une map persistante, avant de le remettre en service, procédez ainsi.

1. Membre arrêté, conservez une copie complète de son répertoire de données et de son répertoire
   de persistance si celui-ci est distinct.
2. Contrôlez les clés concernées sur une copie isolée du cluster et de ses clients, à partir des
   écritures confirmées par l’application. Relever la limite peut permettre le démarrage tout en
   rendant visible une valeur refusée.
3. En cas d’écart, restaurez une [sauvegarde](#maps-persistantes) vérifiée dans un cluster vide du
   même nombre de partitions. Une restauration par fusion peut conserver une valeur rejetée de
   version plus récente. Rejouez les écritures confirmées depuis cette sauvegarde. Sans source
   fiable, gardez le membre isolé pour réconciliation. Ne tronquez pas le journal, qui peut aussi
   contenir des écritures valides ultérieures.

Mesuré sur 10 millions d’entrées (valeurs de 128 octets) : 4 Mio de tas au lieu de 3 Go, 235 octets
par entrée au lieu de 319, et en 30 s de lectures et d’écritures des pauses de 12 ms au plus
(0,1 s au total) au lieu de 300 ms (3 s au total), pour un débit du même ordre. Le nœud rend la
mémoire à son arrêt. `OffHeapPartitionStore` reste utilisable seul, comme `partitionStore` de toutes
les maps d’un nœud.

## Traitements sur le primaire (entry processors)

Un `EntryProcessor` est du code envoyé au primaire de la clé, qui lit et modifie l'entrée sur place,
sous le verrou de sa partition : une lecture-modification-écriture atomique en un seul aller-retour,
sans boucle de compare-and-set ni valeur qui fait l'aller et le retour.

```java
LegioMap<String, Integer> stock = legio.memberMap("stock");
int left = stock.executeOnKey("apples", entry -> {
    int n = entry.exists() ? entry.value() : 0;
    if (n == 0) throw new IllegalStateException("plus de pommes");  // rien n'est écrit, l'exception revient ici
    entry.setValue(n - 1);                                          // gardé au retour, puis copié aux sauvegardes
    return n - 1;                                                   // renvoyé à l'appelant
});
Map<String, Integer> some = stock.executeOnKeys(Set.of("pears", "plums"), processor);  // une requête par membre
Map<String, Integer> all = stock.executeOnEntries(processor);                          // chaque entrée, sur son primaire
```

- **Où.** Sur le primaire, verrou de partition tenu : aucune autre écriture de la partition ne passe
  entre la lecture et l'écriture. Gardez le traitement court ; il ne doit ni attendre ni appeler le
  cluster (pas d'opération de map dedans). Les sauvegardes reçoivent la **valeur écrite**, avec
  l'époque du primaire, jamais le traitement. Le niveau de cohérence de la map (`withConsistency`)
  s'applique comme pour un `put` : `QUORUM` et `ALL` réconcilient les copies avant le traitement et
  attendent leurs accusés après.
- **Code.** Comme une tâche (`Mandatum`) : sérialisation Java, variables capturées comprises. Le
  primaire désérialise le traitement, la clé et la valeur : leurs classes doivent être sur son
  classpath, ou venir d'une application déployée (`legio.applications().processor("billing-v1", p)`).
  Un processeur déployé exige `legio-compute` sur chaque primaire potentiel.
  Le résultat revient par le sérialiseur configuré.
- **Échecs.** Une exception du traitement n'écrit rien et est relancée chez l'appelant (une
  exception vérifiée enveloppée dans une `LegioException`). `executeOnKey` exécute le traitement au
  plus une fois : si sa réponse se perd (primaire tombé après l'avoir appliqué, ou muet pendant
  `callTimeout`), l'appelant lève une `UnknownOutcomeException` au lieu de le relancer.
  `executeOnKeys` et `executeOnEntries` non plus : chaque membre traite sa part pendant au plus un
  quart de `callTimeout`, rend ce qui est fait et la suite repart aussitôt, à partir de la clé où
  il s'est arrêté (un lot de plusieurs millions d'entrées ne fait donc pas expirer l'appel). Un
  membre qui a reçu sa part et ne répond pas fait lever une `UnknownOutcomeException` ; seule une
  part qui n'a pas pu partir est renvoyée.
- **Plusieurs clés.** `executeOnKeys` traite chaque clé, présente ou non, atomiquement pour elle
  seule ; `executeOnEntries` visite chaque partition une fois sur son primaire du moment (une entrée
  supprimée avant son tour est sautée, une entrée ajoutée pendant le parcours peut l'être ou non). Les
  résultats `null` ne sont pas dans la map rendue. Si le traitement échoue sur certaines clés, les
  autres gardent leurs changements et la méthode lève une `LegioException` (première cause, les
  suivantes en `suppressed`).
- **Map chiffrée** : refusé avant tout envoi, les membres n'ont pas la clé.
- `MapStats.processorRuns()` compte les traitements exécutés par chaque primaire (console web :
  carte « Traitements »).

### Entrées qui vérifient un prédicat

`removeAll(predicate)` et `executeOnEntries(processor, predicate)` agissent sur les entrées qui vérifient le prédicat,
trouvées par les membres qui les détiennent. Aucune clé ne vient chez l'appelant pour les choisir.

```java
// sur un membre : prédicat et traitement Java, résultats du traitement par clé
LegioMap<String, Order> orders = legio.memberMap("orders");
long removed = orders.removeAll(Predicates.equal("status", "closed"));
Map<String, Long> totals = orders.executeOnEntries(processor, Predicates.equal("status", "paid"));

// partout, Nuntius compris : du texte, et le nombre d'entrées
io.fginc.legio.api.LegioMap<String, String> states = legio.map("states");
long blocked = states.removeAll(new MapPredicate("this = 'blocked'"));
long closed = states.executeOnEntries(new Compute.Processor(Compute.Mutation.SET, "closed"), new MapPredicate("this = 'paid'"));
```

- **Atomicité.** Par clé, jamais pour l'appel entier. Le primaire choisit une entrée, puis teste de
  nouveau le prédicat sous le verrou de la partition, juste avant le changement : une entrée modifiée entre-temps
  par une autre écriture est laissée si elle ne le vérifie plus. Le prédicat s'exécute donc jusqu'à deux fois par
  entrée et doit être une fonction pure et rapide de l'entrée.
- **Quelles entrées.** Une entrée présente pendant tout l'appel est examinée une fois, même si sa
  partition change de membre entre-temps. Une entrée ajoutée, ou qui se met à vérifier le prédicat, pendant l'appel
  peut être traitée ou non. Seules comptent les entrées vivantes en mémoire : une clé que seule la
  [base externe](#map-devant-une-base-de-données) détient n'est ni chargée ni supprimée.
- **Index.** Une condition de `Predicates`, ou un `MapPredicate`, utilise les [index](#requêtes) de la map
  comme une requête. Sans index utilisable, chaque membre parcourt les entrées dont il est primaire.
- **Mêmes effets que clé par clé.** Listeners, near caches, base externe, sauvegardes, durées de vie,
  statistiques et niveau de cohérence : comme `remove` et `executeOnKey`. Tester une entrée ne renouvelle pas son inactivité.
- **Échecs.** Une exception du prédicat ou du traitement laisse son entrée inchangée ; les autres
  continuent, puis l'appel lève une `LegioException` avec le nombre d'entrées et les premières causes. Si l'appel
  s'arrête après avoir changé quelque chose, ou peut-être changé, il lève une `UnknownOutcomeException` : un membre
  n'a pas répondu, la base a refusé une écriture, trop peu de copies ont répondu. Toute autre exception signifie que rien n'a changé.
- **Jamais deux fois.** Une requête qu'un membre a pu recevoir n'est pas renvoyée. Après une
  `UnknownOutcomeException`, rappeler `removeAll` est sans danger. Rappeler `executeOnEntries` exécute de nouveau le
  traitement sur les entrées qui vérifient encore le prédicat : choisissez un prédicat que le changement rend faux, comme `status = 'paid'` ci-dessus.
- **Mémoire et taille.** Un membre garde au plus 10 000 clés et environ 1 Mio de valeurs à la fois par
  appel. Il répond après un quart de `callTimeout` ou 1 Mio de résultats, à une entrée près, et la suite repart de
  là. L'appelant de la forme Java garde tous les résultats non `null` : rendez `null` quand il n'y a rien à
  savoir. La forme commune ne renvoie qu'un nombre.
- **Ce qu'un client peut envoyer.** Du texte, jamais du code : un `MapPredicate` de 4 096 caractères et 32
  comparaisons au plus, et les traitements `SET`, `APPEND` et `REMOVE` de `Compute.Processor`. Les prédicats et traitements
  Java partent d'un membre, avec leurs classes sur les primaires. Une entrée qui vérifie le prédicat sans être du texte
  reste inchangée et l'appel se termine par une `ClassCastException`, une fois les autres traitées.
- **Droits en HTTP.** Les deux demandent l'opérateur, comme `clear`, car elles peuvent toucher toute la
  map ; `executeOnEntries` demande aussi un serveur avec jeton. Un client qui a `rw` sur la map reçoit 403 : il peut
  lire des pages et utiliser `removeAll(clés)`.
- **Map chiffrée** : refusé avant tout envoi, les membres n'ont pas la clé.

## Clés d'affinité

Une clé tombe dans la partition que donnent ses octets, la même dans toutes les maps. Une clé qui
implémente `AffinityKey` va là où va son affinité : les commandes d'un client rejoignent le client,
dans la même partition, donc sur le même primaire et les mêmes sauvegardes. Un traitement, une tâche
`submitToKeyOwner` ou un `executeOnKeys` sur des clés liées restent alors sur un seul membre.

```java
record OrderKey(String orderId, String customerId) implements AffinityKey {
    public Object affinityKey() { return customerId; }
}
customers.put("C-7", customer);                      // partition de "C-7"
orders.put(new OrderKey("O-1", "C-7"), order);       // même partition
orders.partitionOf(new OrderKey("O-1", "C-7"));      // == customers.partitionOf("C-7")
orders.ownerOf(new OrderKey("O-1", "C-7"));          // primaire du moment (Optional<Member>)
executor.submitToKeyOwner("customers", "C-7", ctx -> /* lit les commandes de C-7 en local */);
```

- **Règles.** Seuls comptent les octets de l'affinité, sérialisée comme une clé : une clé simple égale
  à l'affinité (`"C-7"`) est dans la même partition. Une affinité qui est elle-même une `AffinityKey`
  est suivie (au plus 16 étapes ; une boucle est refusée). `null` : pas d'affinité. Deux clés ne sont
  égales que si leurs octets le sont ; l'affinité ne choisit que la partition. Beaucoup de clés pour
  une seule affinité font une grosse partition : prenez une affinité aux nombreuses valeurs (un client,
  pas un pays).
- **Stockage.** La clé est stockée derrière un en-tête de 9 octets (`0x3D`, le hachage de placement
  et son complément), lu par tous les membres sans les classes de l'application. Les autres clés ne
  changent pas. Un sérialiseur remplacé (`LegioConfig.Builder.serializer`) ne doit pas écrire de clé
  qui commence ainsi (le sérialiseur intégré n'en écrit jamais).
- **Map chiffrée** qui protège ses clés : l'en-tête porte un HMAC du hachage de l'affinité, le même
  dans toutes les maps. Les clés d'affinités égales restent ensemble entre maps chiffrées ; une clé
  simple d'une telle map ne les rejoint pas (son HMAC dépend de la map). Les membres voient quelles
  entrées partagent une affinité, jamais laquelle.
- Pas encore de transaction sur plusieurs clés : l'affinité en est la condition, pas la garantie.

## Requêtes

Pour un premier cluster embarqué, ajoutez [`legio-query`](../../legio-query/README.fr.md)
à l’appelant et à chaque membre de données. Le serveur et la console l’incluent.
Le cœur seul suffit pour les opérations sur clé et les parcours simples.

Une requête s'exécute **là où sont les données** : chaque membre de données teste, en parallèle des
autres, les entrées dont il est primaire, et ne renvoie que ce qu'on lui demande. Rien d'autre ne
traverse le réseau : ni les entrées qui ne correspondent pas, ni, pour une projection ou une
agrégation, les entrées elles-mêmes.

```java
import io.fginc.legio.query.Aggregators;
import static io.fginc.legio.query.Predicates.*;

LegioMap<String, Person> people = legio.memberMap("people");
Collection<Person> adults = people.values((id, p) -> p.age() >= 18);           // n'importe quel code
Set<String> parisians    = people.keySet(equal("city", "Paris"));             // peut utiliser un index
Set<Map.Entry<String, Person>> young = people.entrySet(and(equal("city", "Lyon"), between("age", 18, 25)));
List<String> names       = people.project(Projection.attribute("name"), greaterThan("age", 90));
long count               = people.aggregate(Aggregators.count(), in("city", "Lille", "Brest"));
double meanAge           = people.aggregate(Aggregators.avg("age"));
Map<String, Long> byCity = people.aggregate(Aggregators.groupBy("city", Aggregators.count()));
```

- **Prédicats.** Une lambda `EntryPredicate` (clé, valeur) teste n'importe quoi ; les conditions de
  `Predicates` (`equal`, `notEqual`, `in`, `greaterThan`, `greaterOrEqual`, `lessThan`, `lessOrEqual`,
  `between`, `and`, `or`, `not`) nomment un **attribut** : composant de record, getter (`name()`,
  `getName()`, `isName()`), champ public ou clé d'une `Map`, chemin pointé pour un objet imbriqué
  (`"address.city"`), `"__key"` pour la clé, `"this"` pour la valeur. Les nombres se comparent par
  leur valeur quel que soit leur type (`30`, `30L` et `30.0` sont égaux), exactement, sauf un attribut
  `double` (ou `float`, élargi en `double`) face à une constante décimale qu'aucun `double` ne porte
  (`new BigDecimal("0.1")`) : elle est d'abord arrondie au `double` le plus proche, comme `==` et `<` en
  Java le verraient ; un `BigDecimal` ou un `long` reste comparé exactement ; les autres valeurs par leur
  ordre naturel, contre une valeur de la même classe seulement ; un attribut `null` ne vérifie
  aucune condition (donc vérifie son `not`).
- **Projections et agrégations.** `project` renvoie une valeur par entrée retenue, calculée sur son
  primaire (`Projection.attribute("name")` ou une lambda). `aggregate` replie les entrées de chaque
  partition sur son primaire et combine ici un résultat partiel par partition : `Aggregators.count`,
  `longSum`, `doubleSum`, `avg`, `min`, `max`, `distinct`, `groupBy(attribut, agrégateur)`, ou votre
  `Aggregator` (zéro, ajout, combinaison, résultat). Les entrées dont l'attribut est `null` sont
  ignorées (sauf par `count`).
- **Index.** Déclarés par map sur chaque membre (`MapConfig.builder().index("city", IndexType.HASH)`,
  `.index("age", IndexType.SORTED)`). Chaque membre indexe les partitions dont il est primaire : il les
  construit dans la seconde où il le devient (ou à la première requête qui en a besoin), les tient à
  jour à chaque changement de la partition (écriture, suppression, expiration, éviction, copie reçue
  en migration), et les oublie quand la partition part. Une condition `equal`/`in` utilise un index
  hash ou trié, un intervalle un index trié ; `and` croise les index de ses conditions, `or` réunit
  ceux de toutes ses branches. L'index ne donne que des candidats, que la requête teste en entier :
  sans index, les réponses sont les mêmes, par parcours. Coût : chaque écriture d'une map indexée
  désérialise la valeur sur son primaire.
- **Ce que voit une requête.** Chaque partition est lue une fois, à un instant, sur le membre qui en
  est le primaire actif (un primaire qui se synchronise après une migration est attendu). Une partition
  dont le primaire a changé avant d'être lue est redemandée à son nouveau primaire, jusqu'à
  `operationTimeout` : le résultat couvre chaque partition exactement une fois, même pendant une panne
  ou une migration. Ce n'est pas un instantané de toute la map : une écriture faite pendant la requête
  peut y être ou non. Une réponse de membre reste bornée (8 Mo, ou la moitié de `callTimeout`) : les
  partitions restantes sont redemandées aussitôt.
- **Code.** Comme un traitement : sérialisation Java, variables capturées comprises ; les membres
  désérialisent le prédicat, la projection ou l'agrégateur, les clés et les valeurs : leurs classes
  doivent être sur leur classpath. Les valeurs projetées et les résultats partiels reviennent par le
  sérialiseur configuré. Une exception du code fait échouer la requête et est relancée chez l'appelant.
  Le code doit être une fonction pure de l'entrée : il peut tourner sur n'importe quel membre.
- **Map chiffrée** : requêtes refusées avant tout envoi (les membres n'ont que des valeurs scellées),
  index refusés à la configuration. Lisez les entrées (`entrySet()`) et filtrez dans votre JVM.
- Démo `queries` : sur trois nœuds et 40 000 produits, `category = tools` (5 000 résultats) répond en
  ~4 ms avec l'index contre ~16 ms en parcours, et `tools` entre 1 et 5 (200 résultats) en ~2 ms
  contre ~16 ms.

## Écouteurs d'entrées

Un écouteur est prévenu de chaque changement d'une map, où qu'il soit fait :

```java
LegioMap<String, Integer> stock = legio.memberMap("stock");
ListenerRegistration registration = stock.addEntryListener(new EntryListener<>() {
    @Override
    public void onEvent(EntryEvent<String, Integer> e) {      // ADDED, UPDATED, REMOVED, EXPIRED, EVICTED
        log.info("{} {} : {} -> {}", e.type(), e.key(), e.oldValue(), e.newValue());
    }

    @Override
    public void onLost(EventsLost loss) {                     // des événements d'une partition ne viendront pas
        log.warn("{} événement(s) perdus sur la partition {}", loss.count(), loss.partition());
    }
}, true);                                                     // true : avec l'ancienne et la nouvelle valeur
registration.close();

stock.addLocalEntryListener(e -> recompute(e.key()), false);  // les clés dont ce nœud est primaire
```

- **D'où.** Le primaire de la clé publie l'événement quand il fait le changement : écriture,
  suppression, expiration (purge ou lecture d'une entrée expirée), éviction. `addEntryListener`
  reçoit ceux de toute la map, par le réseau ; `addLocalEntryListener` ceux des partitions dont son
  nœud est primaire, sans réseau, au moment du changement (rien sur un membre « lite »).
- **Ordre et livraison.** L'écouteur est appelé sur un thread de son nœud, un événement après
  l'autre, dans l'ordre des changements de chaque clé. Chaque événement a une place dans le flux de
  sa partition (époque du primaire, numéro) : un événement reçu deux fois est écarté, un événement
  en retard est attendu (`callTimeout`), et ceux qui ne viendront pas sont signalés par `onLost`.
  Rien n'est perdu en silence, sauf l'événement d'une écriture que son primaire n'a ni envoyé ni
  répliqué avant de tomber en panne : l'écriture est perdue avec lui.
- **Changement de primaire.** Un départ ou une arrivée ne perd rien : le membre qui part envoie ses
  derniers événements avant de quitter, et celui qui prend une partition reçoit les abonnements
  avec la copie. Après une panne, le nouveau primaire repart de la dernière place qu'il connaît
  (copiée avec les écritures) : l'écouteur reçoit la suite, ou un `onLost` pour l'écart.
- **Au moins une fois.** Une écriture relancée après un changement de primaire (le client n'a pas
  eu de réponse) produit un deuxième événement, avec la même nouvelle valeur.
- **Files bornées.** Le primaire garde au plus 10 000 événements et 64 Mio de clés et valeurs par
  abonné injoignable ou lent ; au delà, les plus anciens sont retirés et l'abonné reçoit `onLost`
  pour chaque partition touchée, même si elle ne change plus. Côté abonné, un écouteur qui a
  10 000 appels ou 64 Mio en retard n'accuse plus les lots reçus : le primaire les garde, puis
  signale ce qu'il a dû retirer. Un écouteur local en retard d'autant reçoit `onLost` pour les
  événements qu'il n'a pas pu garder, une fois rattrapé.
- **Map chiffrée.** Les événements partent scellés et sont ouverts dans la JVM de l'écouteur, qui a
  les clés : il reçoit les clés et valeurs en clair. Avec `encryptKeys` (par défaut), la clé
  d'origine n'est que dans la valeur scellée : les événements transportent donc la valeur même si
  l'écouteur ne la demande pas (elle ne lui est pas remise).
- **Statistiques.** `MapStats.events()` compte les événements envoyés (un par écouteur atteint),
  `MapStats.listeners()` les écouteurs enregistrés ; la console web les affiche.
- **Limites.** `clear()` ne publie pas d'événement par entrée. Une partition qui change de primaire
  pendant l'enregistrement de l'écouteur commence à son premier événement reçu. Une expiration est publiée
  par le primaire, une fois ; s'il tombe juste après l'avoir publiée, le suivant peut la publier à nouveau.
  Une copie de secours sans nouvelle de son primaire purge une entrée une minute après sa fin, sans
  événement. Un événement dont la clé ou la valeur est illisible ici est écrit dans le journal et signalé par `onLost`.

### Une clé ou un prédicat

Avec une clé ou un prédicat, le primaire teste chaque changement et n'envoie que ceux qui sont choisis : les autres
n'occupent ni file ni réseau.

```java
LegioMap<String, Order> orders = node.memberMap("orders");
orders.addEntryListener("order-7", e -> show(e.newValue()), true);               // one key, present or not
orders.addEntryListener(Predicates.where("status = 'late'"), e -> alert(e.key()), false);   // the late orders
```

Une clé peut être absente à l'inscription. L'écouteur la suit quand elle est créée, supprimée puis créée
à nouveau. Un prédicat voit les entrées qui le vérifient comme une map à part :

| Ancienne valeur | Nouvelle valeur | Événement | Valeurs envoyées avec `includeValue` |
|---|---|---|---|
| absente ou hors prédicat | vérifie | `ADDED` | la nouvelle |
| vérifie | vérifie | `UPDATED` | les deux |
| vérifie | hors prédicat | `REMOVED` | l'ancienne |
| vérifie | aucune : supprimée, expirée ou évincée | `REMOVED`, `EXPIRED` ou `EVICTED` | l'ancienne |
| hors prédicat | hors prédicat, ou aucune | rien | |

Les événements sont les mêmes sans `includeValue`. Une valeur hors prédicat n'est jamais envoyée : un `REMOVED`
ne veut donc pas dire que l'entrée a quitté la map. Lisez la clé pour le savoir.

- **Pertes.** Un écouteur filtré a son propre flux numéroté. Un changement qu'il n'a pas choisi n'est jamais signalé
  perdu, et une perte signalée ne compte que des changements choisis. Les copies reçoivent ce numéro avec
  les écritures : un nouveau primaire sait combien d'événements choisis manquent. Le nombre vaut -1 quand l'écouteur
  est resté coupé assez longtemps pour que les membres l'oublient.
- **Quels prédicats.** Sur un membre, tout `EntryPredicate`, envoyé par sérialisation Java comme pour une requête.
  L'inscription lève une `LegioException` si un membre ne peut pas le lire. Il s'exécute sur le primaire
  pendant l'écriture, sous le verrou de la partition : gardez-le rapide, et fonction pure de l'entrée. S'il lève une
  exception, l'écriture réussit et l'écouteur reçoit un événement perdu.
- **Coût.** Chaque écriture teste tous les écouteurs filtrés de sa map. Pour plusieurs clés, un prédicat comme
  `__key = 'a' or __key = 'b'` coûte moins qu'un écouteur par clé.
- **Map chiffrée.** Un écouteur sur une clé fonctionne. Un prédicat est refusé, car les membres n'ont que des
  valeurs scellées.

### Écouter depuis un client

Le contrat commun a les trois mêmes formes, sur la map, sur une clé et sur un `MapPredicate`. Elles fonctionnent
sur un membre et avec Nuntius :

```java
LegioMap<String, String> cities = legio.map("cities");           // a member, or Nuntius.connect(uri, token)
Registration paris = cities.addEntryListener(new MapPredicate("this = 'Paris'"), new MapListener<>() {
    @Override
    public void onEvent(MapEvent<String, String> e) {
        show(e.type(), e.key(), e.newValue());
    }

    @Override
    public void onLost(int partition, long count) {              // -1: unknown, also after a reconnection
        reload();
    }
}, true);
paris.close();
```

- **Prédicat en texte.** Un client n'envoie pas de code : un `MapPredicate` contient le `where` d'une
  [requête](#requêtes), 4 096 caractères et 32 comparaisons au plus. `__key` et `this` sont les textes écrits par
  les codecs. Mettez leurs constantes entre apostrophes : `this = '42'`.
- **Serveur plus ancien.** Sans la capacité `map-entry-listener/1`, l'appel lève une
  `UnsupportedCapabilityException`.
- **Reconnexion.** Les événements survenus pendant que le client est déconnecté ne sont pas gardés. Nuntius se
  reconnecte, à un autre serveur si nécessaire, et appelle `onLost(-1, -1)` : relisez les entrées suivies. Si le serveur refuse
  définitivement, par exemple parce que le jeton a été retiré, `onEnd` est appelé et rien ne vient après.
- **Limites.** Chaque écouteur est un flux ouvert. Un serveur en accepte 8 par identité et retire les plus anciens
  événements d'un client en retard de plus de 256 événements, ce que `onLost` signale.
- **Pas un abonnement durable.** Un écouteur vit aussi longtemps que son membre ou son client. Un lecteur
  qui doit rattraper ce qu'il a manqué peut utiliser un topic, qui garde ses derniers messages.

`watch(map, clé)` utilise le même filtre : seuls les changements de cette clé arrivent au serveur et au client.

### Écouter une map répliquée

Une [map répliquée](../REFERENCE.fr.md#structures-distribuées) a les trois mêmes formes, sur un membre et dans le contrat
commun. Le prédicat est une fonction Java sur un membre, un `MapPredicate` dans le contrat commun.

```java
ReplicatedMap<String, Rate> rates = legio.memberReplicatedMap("rates");
ListenerRegistration all = rates.addEntryListener(e -> show(e.type(), e.key(), e.newValue()), true);
rates.addEntryListener("EUR/USD", e -> recompute(), false);                      // one key, present or not
rates.addEntryListener((pair, rate) -> rate.late(), e -> alert(e.key()), false); // the late rates
all.close();
```

**Les événements sont ceux de la copie locale.** Ils disent ce que montrent les lectures de ce membre, pas ce que font les autres.
Avec Nuntius, la copie est celle du serveur qui tient le flux.

| Événement | Quand |
|---|---|
| `ADDED`, `UPDATED`, `REMOVED` | La copie montre une autre valeur qu'avant, après une écriture faite ici ou reçue d'un autre membre |
| `EXPIRED` | L'[échéance](#durée-de-vie-dans-une-map-répliquée) est passée : en une seconde environ, ou juste avant l'événement d'une écriture qui arrive plus tôt |
| Aucun | Un changement qui ne montre rien de nouveau : mêmes octets réécrits, écriture plus ancienne reçue en retard, message reçu deux fois, réparation entre copies |

- **Ordre.** Un seul ordre pour toute la copie : celui dans lequel elle a appliqué les changements. Deux membres peuvent recevoir
  des suites différentes : deux écritures faites l'une après l'autre sur un membre peuvent arriver dans l'autre ordre sur un autre. Elles finissent
  sur le même contenu une fois les copies convergées.
- **Valeurs remplacées en chemin.** Si une clé change deux fois avant que le premier changement n'arrive sur ce membre, seul le second
  est annoncé. Ce n'est pas une perte : la copie n'a jamais montré la première valeur.
- **Fusion après une coupure.** Le membre annonce la différence entre ce qu'il montrait et ce qui a gagné. Une écriture faite pendant la
  coupure peut donc être annoncée ici par `ADDED`, puis par `UPDATED` ou `REMOVED` si l'autre côté gagne.
- **Expiration.** Chaque membre l'annonce une fois, sur sa propre horloge, même coupé des autres, avec la
  dernière valeur qu'il montrait. Un membre qui arrive n'annonce rien des entrées expirées avant.
- **Membre récent.** L'écouteur reçoit les changements qui suivent son inscription, y compris les entrées qu'un nouveau
  membre est encore en train de recevoir. Pour suivre le contenu, inscrivez-vous d'abord, puis lisez la map.
- **Écouteur lent.** Chacun a sa file et sa tâche. Il ne retarde ni les écritures ni les autres écouteurs.
  Avec 10 000 événements ou 64 Mio en attente, les suivants sont écartés jusqu'à ce qu'il ait rattrapé son retard. Il reçoit alors `onLost`
  avec leur nombre, puis la suite. La partition vaut toujours -1.
- **Prédicat.** Il s'exécute dans la tâche de l'écouteur. S'il lève une exception, `onLost` signale le changement. Le nombre d'événements
  écartés par une file pleine comprend ceux que le prédicat n'aurait pas choisis.
- **`clear`.** Un `REMOVED` par entrée, contrairement à une map partitionnée.
- **Depuis un client.** Capacité `replicated-entry-listener/1`. Les règles de [la section précédente](#écouter-depuis-un-client)
  s'appliquent. Après une reconnexion à un autre serveur, les événements continuent depuis une autre copie, qui peut avoir un peu de retard :
  relisez la map.

## Vue locale par requête

Une vue (`QueryCache`) est une copie locale, en lecture seule, des entrées qui vérifient un prédicat. Les membres envoient
une fois les entrées choisies, puis chacun de leurs changements. Une lecture est une recherche dans votre JVM, sans requête.

```java
LegioMap<String, String> orders = legio.map("orders");           // a member, or Nuntius.connect(uri, token)
try (QueryCache<String, String> late = QueryCache.open("late", orders, new MapPredicate("this = 'late'"))) {
    if (!late.awaitReady(Duration.ofSeconds(10))) return;        // every matching entry is here
    String order = late.get("order-7");                          // null: not late
    Map<String, String> all = late.entries();                    // a copy of the whole view
    if (late.state() == QueryCache.State.STALE) warn(late.status().staleFor());
}
```

Ajoutez [`io.fginc.legio:legio-query-cache`](../../legio-query-cache/README.fr.md) à l'application qui ouvre la
vue. Les membres n'ont besoin de rien de plus. Sur un membre, `memberMap` donne aussi une vue d'objets Java, avec une condition
écrite en Java :

```java
LegioMap<String, Order> orders = node.memberMap("orders");
var large = QueryCache.<String, Order>open("large", 50_000, f -> orders.follow((id, o) -> o.amount() > 1000, f));
```

| État | Sens | Une lecture |
|---|---|---|
| `LOADING` | les entrées ne sont pas encore toutes là | lève `IllegalStateException` |
| `READY` | toutes les entrées choisies sont là | répond |
| `STALE` | des changements peuvent manquer ; la vue se recharge seule | répond avec les dernières entrées connues |
| `CLOSED` | fermée, ou terminée pour la raison donnée par `status().cause()` | lève `IllegalStateException` |

- **Ce qui entre et sort.** Une entrée entre quand sa valeur commence à vérifier le prédicat. Elle sort quand elle ne le
  vérifie plus, est supprimée, expire ou est évincée. `clear` vide la vue. Une entrée lue dans le `MapStore` entre
  comme une écriture. Une entrée expirée peut rester visible quelques secondes, jusqu'à la purge par son primaire.
- **Cohérence des lectures.** Une vue suit la map avec un retard : le temps d'un trajet réseau, plus quand les membres
  ou le lecteur sont chargés. Les changements d'une clé arrivent dans leur ordre. Ceux de clés différentes ne sont pas ordonnés,
  et `entries()` n'est pas une photo de la map à un instant. Une écriture n'est pas visible aussitôt pour son auteur.
  Lisez la map elle-même (`get`) quand il vous faut la dernière valeur.
- **Vue périmée.** Un changement de primaire, un événement perdu, une coupure, la perte du quorum de lecture ou un lecteur lent
  rend la vue `STALE`. Seules les partitions en doute sont relues, chez leur primaire, aussi longtemps qu'il le faut. Un client qui se
  reconnecte recharge tout, depuis n'importe quel serveur prêt.
- **Une coupure ne se voit pas aussitôt.** Une vue qui ne reçoit plus rien reste `READY` jusqu'à ce que son membre constate
  l'absence des autres, ou pendant 10 secondes sur un client.
- **Mémoire du lecteur.** Une vue garde au plus 10 000 entrées par défaut, ou le `maxEntries` que vous donnez. La borne
  compte des entrées, pas des octets : multipliez-la par la taille d'une entrée. Une entrée de trop ferme la vue et la libère, avec la raison
  dans `status()`. Elle ne répond jamais avec une partie des entrées. Deux vues, même de même nom, gardent chacune leurs
  propres entrées.
- **Mémoire des membres.** Chaque vue ouverte a la file d'un [écouteur d'entrées](#écouteurs-dentrées) sur chaque membre de
  données : 10 000 changements et 64 Mio au plus. Au delà, le membre retire les plus anciens et la vue se recharge. Le membre
  sur lequel vous ouvrez la vue, ou le serveur d'une vue distante, en garde au plus autant quand le lecteur est lent.
- **Coût.** Ouvrir une vue, et la recharger, lit toutes les entrées des partitions concernées : les index ne servent
  pas. Chaque écriture teste le prédicat sur l'ancienne et la nouvelle valeur, sous le verrou de la partition. Une vue distante
  occupe un des 8 flux d'événements de son appelant.
- **Fermez-la.** `close()` arrête les mises à jour sur chaque membre et libère les entrées. Une vue abandonnée
  sans être fermée l'est quand le ramasse-miettes la trouve, avec un avertissement dans le journal.
- **Prédicat qui échoue.** L'entrée est laissée de côté, et `status().unreadable()` la compte. De même pour une valeur
  que le codec ne sait pas lire.
- **Map chiffrée.** Une vue est refusée, car les membres n'ont que des valeurs scellées.

La vue repose sur `LegioMap.follow(prédicat, suiveur)`, qui donne l'état puis chaque différence à votre propre
`MapFollower`. Utilisez-le pour garder les entrées dans une autre structure. Le client Python l'a aussi, mais pas la vue.

## Near cache

Un membre embarqué qui configure un cache local doit ajouter [`io.fginc.legio:legio-nearcache`](../../legio-nearcache/README.fr.md).
Le starter Spring Boot le fournit déjà.

Une application qui lit une map bien plus qu'elle ne l'écrit (un membre « lite », un référentiel de
prix, de droits, de paramètres) garde dans sa mémoire les entrées qu'elle a lues : la lecture
suivante ne passe plus par le réseau. Le réglage ne concerne que les JVM qui lisent ; les membres de
données n'en ont pas besoin.

```java
LegioConfig.builder()
    .liteMember(true)
    .map("catalogue", MapConfig.builder()
        .nearCache(NearCacheConfig.builder().maxSize(50_000).build())
        .build())

LegioMap<String, Produit> catalogue = legio.memberMap("catalogue");
catalogue.get("p7");                                   // primaire, puis gardé ici
catalogue.get("p7");                                   // mémoire locale, sans réseau
NearCacheStats stats = catalogue.nearCacheStats();     // succès, échecs, invalidations, remises à zéro
```

| Réglage (`NearCacheConfig`) | Défaut | Rôle |
|---|---|---|
| `maxSize` | `10 000` | Entrées gardées ; au-delà, éviction |
| `evictionPolicy` | `LRU` | La moins récemment lue de sa partition part ; `LFU` ou votre `EvictionPolicy` choisit parmi les 16 moins récentes de la partition |
| `timeToLive` | `5 min` | Durée maximale d'une entrée dans le cache depuis sa lecture ; `0` : sans limite |
| `maxIdle` | `0` (jamais) | Une entrée non relue dans le cache pendant ce délai part |
| `cacheMisses` | `false` | Retient aussi les clés absentes |
| `invalidateOnChange` | `true` | Abonne la JVM aux changements. Avec `false`, `timeToLive` devient obligatoire et la durée de vie de la valeur reste respectée. |

- **Ce qui passe par le cache.** `get` et `containsKey` d'une clé, au niveau par défaut ou `ONE`.
  `QUORUM` et `ALL`, les requêtes, `entrySet`, `size`, les traitements et les statistiques vont
  toujours aux membres, comme la lecture qui décide une [écriture vérifiée](#écritures-vérifiées-par-type)
  ou la comparaison de `replace(k, ancienne, nouvelle)` et `remove(k, v)` d'une map chiffrée. Un succès du cache ne compte pas comme une lecture sur le primaire
  (`MapStats.hits`, durée d'inactivité, éviction LRU de la map).
- **Expiration.** Le primaire indique la durée de vie restante de la valeur, limitée par le
  délai d’inactivité de l’entrée. Le cache la décompte dès le départ de la requête et vérifie
  aussi ses propres limites. Une lecture locale ne prolonge pas l’échéance fixée par le primaire.
  Si l’ancien primaire ne communique aucune durée, la JVM retourne la valeur sans la garder.
- **Invalidation.** À la première lecture, la JVM s'abonne au flux d'événements de la map (le même
  que les [écouteurs](#écouteurs-dentrées), sans les valeurs). Chaque changement fait par un
  primaire (écriture, suppression, expiration, éviction, traitement, `clear`) retire la clé du
  cache, en général en moins d'une milliseconde sur un réseau local. Toute la partition est retirée
  quand le flux montre un trou, quand un nouveau primaire prend la partition, quand un primaire
  fusionne des copies (retour d'une coupure réseau, comparaison des copies, réparation à la
  lecture) et quand la map est vidée. Une écriture faite par la JVM retire sa propre copie avant de
  partir et au retour : elle relit ce qu'elle a écrit.
- **Course lecture/écriture.** Une lecture réserve sa clé avant de partir ; une invalidation qui
  arrive avant la réponse annule la réservation, et la valeur lue n'est pas gardée. Une réponse
  d'un primaire d'une époque plus ancienne que celle du flux (table en retard) n'est pas gardée.
- **Garantie.** Cohérence finale : une lecture servie par le cache renvoie une valeur que la map a
  eue, éventuellement en retard. Le retard est borné par l'arrivée de l'invalidation, ou de la
  remise à zéro de la partition (au plus `callTimeout` après le retour du flux, réenregistré chaque
  seconde) ; et, quoi qu'il arrive, par `timeToLive`, filet pour une perte qu'aucun flux ne
  montre (un primaire qui tombe avec une écriture ni répliquée ni annoncée, un `clear` pendant une
  migration). Pas de lecture monotone d'une JVM à l'autre.
- **Map chiffrée.** Le cache est sous la couche de chiffrement : il garde les valeurs scellées et
  les HMAC des clés, jamais le texte en clair ; chaque succès rouvre la valeur (AES-GCM).
- **Protection split brain.** Une map qui protège ses lectures (`quorumOn` `READS` ou
  `READS_AND_WRITES`) ne sert rien depuis le cache tant que la JVM ne voit pas `minClusterSize`
  membres de données : le cache de la map est vidé et la lecture échoue en `QuorumException`, comme
  sans near cache. Avec `WRITES` (défaut), les lectures ne sont pas protégées et le cache sert.
- **MapLoader.** Le cache est au-dessus du chemin de lecture normal : une valeur chargée par le
  primaire est gardée comme une autre. Un chargement ne publie pas d'événement : avec
  `cacheMisses`, une clé retenue absente puis chargée ailleurs (ligne ajoutée à la base sans passer
  par Legio, `loadAll` lancé par une autre JVM) n'est vue qu'après `timeToLive`.
- **Statistiques.** `nearCacheStats()` : entrées, octets, succès, échecs, invalidations, remises à
  zéro de partitions, évictions, expirations, et `hitRatio()`.
- **Limites.** Valeurs gardées sérialisées : chaque succès désérialise (pas encore d'option
  « objets tels quels » pour des valeurs immuables). Une partition dont deux membres se disent
  primaires après une coupure (époques en désaccord) n'est plus gardée en cache jusqu'à la prochaine
  prise de la partition : ses lectures vont au primaire.
