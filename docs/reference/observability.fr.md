[Guide de Legio](../README.fr.md) / [Référence](../REFERENCE.fr.md) · [English](observability.md)

<!-- À garder synchronisé avec observability.md. -->

# Métriques, traces et console web

Ce qu’un membre expose pour être observé.

## Métriques et traces

Chaque `legio-server` expose `GET /metrics` sur son port HTTP, au format texte Prometheus 0.0.4.
Pour un serveur local sans authentification, essayez `curl http://localhost:8080/metrics`.
Depuis une autre machine, réglez un jeton ou [`LEGIO_HTTP_BIND_ADDRESS`](configuration.fr.md#configuration).
Si les jetons sont activés, donnez à Prometheus un client [avec le seul droit `metrics`](../guides/metrics-grafana.fr.md#autoriser-prometheus-à-lire-les-métriques),
dans l’en-tête `Authorization: Bearer …` sur HTTPS. Le jeton opérateur convient aussi, pas les jetons limités à des maps. Un nœud peut aussi
[envoyer ces mesures par OTLP](../guides/metrics-grafana.fr.md).

Configurez une cible par nœud. Ces mesures ne portent aucun nom de map ou de lot ni aucune clé.
Pour obtenir le nombre total d’entrées primaires, utilisez `sum(legio_primary_entries)` sur les
nœuds d’un même cluster. Les copies de secours sont comptées séparément.

| Jauges | Portée |
|---|---|
| `legio_ready` | Nœud prêt (1) ou non (0) |
| `legio_members_alive`, `legio_members_suspect` | Membres vus par ce nœud |
| `legio_partitions_at_risk`, `legio_migrations` | Partitions à risque et migrations vues par ce nœud |
| `legio_file_blocks_at_risk` | Blocs de fichiers sans toutes leurs copies, dans les partitions primaires de ce nœud : à additionner sur les nœuds ([détails](files.fr.md#copies-dun-fichier)) |
| `legio_primary_partitions`, `legio_backup_partitions` | Partitions détenues localement |
| `legio_primary_entries`, `legio_backup_entries` | Entrées locales |
| `legio_primary_bytes`, `legio_backup_bytes` | Octets des clés et valeurs sérialisées locales |
| `legio_expiry_lag_seconds` | Temps le plus long pendant lequel une [entrée expirée](maps.fr.md#expiration-taille-maximale-et-statistiques) peut en ce moment garder sa mémoire sur ce nœud avant que la purge la libère : une seconde par tranche de 10 000 entrées sur un petit nœud, 30 à 60 secondes sur un grand. Au-delà, la purge prend du retard : trop d'entrées pour un seul nœud, ou un disque lent |
| `legio_anti_entropy_round_seconds` | Durée de la dernière [comparaison des copies](cluster.fr.md#réparation-en-arrière-plan) avec les sauvegardes, ou de celle en cours dès qu'elle a duré plus longtemps ; 0 avant la première. Croît avec les données du nœud, à peine avec les écritures. Au-delà de `antiEntropyInterval`, les tours s'enchaînent presque sans repos : allongez l'intervalle |
| `legio_placement_topology_aware` | 1 quand le placement des copies suit la [topologie](cluster.fr.md#topologie) (zone, hôte) de tous les membres de données |
| `legio_placement_degraded_partitions` | Partitions dont deux copies partagent un hôte, un rack ou une zone : pas assez de zones ou d'hôtes |
| `legio_placement_undeclared_members` | Membres de données sans topologie alors que d'autres en déclarent une : la topologie est ignorée |
| `legio_topology_zones`, `legio_topology_hosts` | Zones et hôtes distincts des membres de données |
| `legio_quorum_protected`, `legio_quorum_missing` | Réglages de map avec `minClusterSize`, et ceux dont ce nœud ne voit pas le minimum : leurs opérations protégées sont refusées ici ([protection split brain](cluster.fr.md#protection-split-brain)) ; alerter sur `legio_quorum_missing > 0` |
| `legio_offheap_used_bytes`, `legio_offheap_reserved_bytes`, `legio_offheap_max_bytes` | Mémoire native des [maps hors tas](maps.fr.md#stockage-hors-tas) de ce nœud : occupée par les entrées, réservée (ce que le processus prend à côté du tas), limite ; absentes sans map hors tas, la limite aussi sans `LEGIO_OFFHEAP_MAX_BYTES` |
| `legio_file_blocks`, `legio_file_block_bytes` | Blocs des fichiers gardés par ce nœud (copies primaires et de secours, déjà comptés ci-dessus) et leurs octets : sur disque avec `LEGIO_FILES_STORE=disk` ([statistiques](files.fr.md#statistiques-des-blocs)) |
| `legio_jobs_registered`, `legio_jobs_finished` | Jobs, tâches périodiques et services [inscrits](compute.fr.md#jobs-répliqués-et-services) dans les partitions primaires de ce nœud, et ceux d’entre eux qui sont terminés : à additionner sur les nœuds. Un job terminé occupe de la mémoire jusqu’à son [retrait](compute.fr.md#retirer-les-jobs-terminés). Absents sans le service de calcul. Après le déplacement d’une partition, le compte redevient juste en 30 s au plus |
| `legio_batch_running` | Lots coordonnés et durables que ce nœud calcule en ce moment |
| `legio_batch_unsaved_indices` | Indices calculés pour ces lots et pas encore enregistrés |
| `legio_batch_idle_seconds` | Temps depuis le dernier enregistrement du plus lent de ces lots, 0 sans lot |
| `legio_batch_saved_indices_total`, `legio_batch_failed_indices_total`, `legio_batch_redone_indices_total` | Compteurs de ce nœud : indices enregistrés, enregistrés en échec, recalculés après une interruption (au plus) |
| `legio_batch_spare_machines` | Machines qui peuvent encore s’arrêter sans bloquer les lots durables. 0 : plus de marge. Négatif : les lots attendent |
| `legio_voters_absent` | Votants CP fixes que ce nœud ne voit pas |

Les lignes `legio_batch_…` et `legio_voters_absent` n’existent que sur les nœuds qui ont le service des lots : un
`legio-server` avec `LEGIO_CP_VOTERS`, ou un membre avec `Batch.COORDINATION`. [Alertes prêtes à copier](../guides/metrics-grafana.fr.md#surveiller-les-lots-durables).

S’y ajoutent les séries `legio_tcp_…` des [échanges TCP](../../legio-metrics/README.fr.md#diagnostiquer-les-échanges-tcp)
et, avec TLS, les séries `legio_tls_…` des [certificats](../../legio-metrics/README.fr.md#suivre-les-certificats).
Les séries `legio_jvm_…` décrivent les [ressources de la JVM](#ressources-de-la-jvm).

Avec `LEGIO_JMX=true`, `legio-server` enregistre aussi un MXBean local, lisible dans JConsole, sans ouvrir
de port JMX distant. [`legio-metrics`](../../legio-metrics/README.fr.md) décrit cet attribut et l’enregistrement
dans une application embarquée.

Pour tracer les opérations sur une clé dans une application embarquée, ajoutez
[`legio-otel`](../../legio-otel/README.fr.md) : chaque appel produit un span, sans clé ni valeur exportée.
`legio-server` peut [envoyer ces traces par OTLP](../guides/traces-grafana.fr.md) sans code, une opération sur cent par
défaut, et les rattacher à la trace de l’appelant HTTP.

### Ressources de la JVM

Ces séries décrivent tout le processus Java qui héberge le nœud. Lues à chaque collecte, elles ne demandent ni
appel aux autres membres ni thread de collecte.

| Série | Type | Unité | Mesure |
|---|---|---|---|
| `legio_jvm_heap_used_bytes` | jauge | octets | Tas Java utilisé |
| `legio_jvm_heap_max_bytes` | jauge | octets | Taille maximale du tas ; absente quand la JVM ne fixe aucune limite |
| `legio_jvm_direct_buffer_bytes` | jauge | octets | Mémoire native des tampons directs NIO, sans les autres allocations natives |
| `legio_jvm_platform_threads` | jauge | threads | Threads de plateforme vivants, sans les threads virtuels |
| `legio_jvm_uptime_seconds` | jauge | secondes | Temps depuis le démarrage de la JVM |
| `legio_jvm_gc_cycles_total` | compteur | cycles | Passages du ramasse-miettes, additionnés sur tous les collecteurs que la JVM déclare |
| `legio_jvm_gc_seconds_total` | compteur | secondes | Durée de ces passages ; certains se déroulent à côté de l’application, ce n’est donc pas son temps de pause |
| `legio_jvm_available_processors` | jauge | processeurs | Processeurs accessibles à la JVM, limite du conteneur comprise |
| `legio_jvm_cpu_seconds_total` | compteur | secondes | Temps CPU du processus, utilisateur et système, tous processeurs confondus |

**Indisponible ou zéro.** Une mesure que la JVM ou le système ne fournit pas est absente de la réponse.
Un `0` a été mesuré.

**Redémarrage.** Les trois compteurs et la durée de marche repartent de zéro avec le processus Java. Un membre embarqué
qui redémarre dans la même JVM change de génération sans les remettre à zéro.

**Deux membres dans une même JVM** partagent ces ressources et publient les mêmes mesures. Ne les additionnez pas : gardez un
seul membre par processus. `sum(legio_jvm_heap_used_bytes)` est juste quand chaque membre a son propre processus, comme
avec `legio-server`.

Le taux CPU se calcule entre deux relevés de la même génération du membre, quel que soit le temps qui
les sépare : la différence de temps CPU divisée par le temps écoulé. Le résultat est le nombre moyen de
processeurs occupés. Divisez-le par les processeurs accessibles pour obtenir une part de la machine ou du conteneur :

```promql
rate(legio_jvm_cpu_seconds_total[5m])                                                  # processeurs occupés
rate(legio_jvm_cpu_seconds_total[5m]) / avg_over_time(legio_jvm_available_processors[5m])   # part, 1 = tous
```

- La fenêtre doit contenir au moins deux relevés : `[5m]` convient à une collecte toutes les 15 ou 60 secondes.
- Quand la génération change entre deux relevés, écartez l’intervalle si vous faites le calcul vous-même. `rate` reconnaît
  un compteur qui retombe, mais le temps CPU utilisé entre le dernier relevé et l’arrêt est perdu.
- Quand le nombre de processeurs change, par exemple avec la limite d’un conteneur, le temps CPU reste juste
  mais la part devient approximative : chaque relevé ne donne que le nombre à cet instant, et
  la moyenne ignore ce qui se passe entre deux relevés. Après une baisse, ou avec un
  `-XX:ActiveProcessorCount` inférieur à ce que le système accorde, la part peut dépasser 1. Le nombre de processeurs occupés
  n’a aucune de ces limites.

Ce taux est indépendant du pourcentage CPU d’[Observatory](../guides/observatory-jvm.fr.md), qui porte sur quelques
secondes et affiche un tiret après dix secondes sans mesure. Collecter l’un ne change pas l’autre.

### Identifier le processus qui a répondu

Un membre garde son identité quand il redémarre, et ses compteurs repartent de zéro. S’ils dépassent leur ancienne
valeur avant la lecture suivante, rien dans le corps ne révèle le redémarrage. Chaque réponse réussie de `GET /metrics`
nomme donc, dans ses en-têtes, le processus mesuré. La casse des noms d’en-têtes est sans importance.

```sh
curl -sS -o /dev/null -D - http://localhost:8080/metrics
```

```text
HTTP/1.1 200 OK
X-legio-member: 0b6f3a52-7c1e-4d0a-9a55-2f7f1f6f9c10
X-legio-generation: 1798617600123
X-legio-sampled-at: 1798621200456
Content-type: text/plain; version=0.0.4; charset=utf-8
```

| En-tête | Signification |
|---|---|
| `X-Legio-Member` | Identifiant du membre qui a répondu, un UUID ou le `nodeId` fixé. Il survit à un redémarrage |
| `X-Legio-Generation` | Génération de son processus, celle de `MemberInfo.generation()` et de `GET /info` : un entier décimal tiré de son heure de démarrage. Elle change à chaque redémarrage |
| `X-Legio-Sampled-At` | Heure du relevé à l’horloge de ce membre, en millisecondes depuis le 1er janvier 1970 UTC |

L’heure est prise sur le serveur juste avant la lecture de la première mesure. Chaque valeur du corps a donc été lue à cette
heure ou après, avant l’envoi de la réponse. Les valeurs sont lues l’une après l’autre : elles ne forment pas un
instantané atomique. Ne comparez que les heures d’un même processus, car les horloges de deux membres peuvent différer.

Les en-têtes décrivent le membre qui a produit le corps, sans aucun appel aux autres. Ils accompagnent `GET` et `HEAD`,
avec le statut 200 seulement : une requête refusée (401, 403), un autre chemin ou une autre méthode ne les porte pas, ni
aucune autre route. Ils ne figurent pas dans le corps, qui ne gagne aucune étiquette. Prometheus les ignore ; ils servent aux
collecteurs qui lisent la réponse HTTP.

Ce client ne donne un débit qu’entre deux relevés du même processus. Sinon, commencez une nouvelle série.

```python
import os
import urllib.request


def scrape(url):
    request = urllib.request.Request(url)
    token = os.environ.get("LEGIO_HTTP_TOKEN")
    if token:
        request.add_header("Authorization", "Bearer " + token)
    with urllib.request.urlopen(request, timeout=5) as answer:
        member = answer.headers["X-Legio-Member"]
        generation = answer.headers["X-Legio-Generation"]
        sampled_at = answer.headers["X-Legio-Sampled-At"]
        lines = answer.read().decode().splitlines()
    process = (member, generation) if member and generation else None
    values = dict(line.rsplit(" ", 1) for line in lines if not line.startswith("#"))
    return process, int(sampled_at) if sampled_at else None, values


def rate(before, after, counter):
    if before[0] is None or before[0] != after[0] or after[1] <= before[1]:
        return None
    return (float(after[2][counter]) - float(before[2][counter])) * 1000 / (after[1] - before[1])
```

Comparez les générations par égalité, pas par ordre. Si l’horloge de la machine a reculé entre deux démarrages, le membre
peut d’abord montrer une génération plus basse, puis en prendre une plus haute quand les autres lui apprennent l’ancienne. Le
collecteur voit alors un changement de plus, sans avoir confondu deux processus.

Un serveur antérieur à la 0.10.0 renvoie le même corps sans ces en-têtes, et un mandataire peut les retirer. Les valeurs
restent valables, mais le client ne sait plus de quel processus elles viennent : il ne doit ni inventer une identité
à partir de l’adresse, ni affirmer qu’il n’y a pas eu de redémarrage. Ici, `rate` renvoie `None`.

## Console web

**Legio Observatory** s’ouvre sur `http://<nœud>:8080/` pour chaque serveur. La page est
en lecture seule. Le jar contient aussi les styles, les scripts et les icônes. Avec
`LEGIO_UI=false` (`legio.ui: false` dans le chart Helm), la page et ses mesures locales sont
désactivées ; `/metrics` reste disponible.

![Legio Observatory sur un cluster de trois serveurs](../images/observatory-clair.jpg)

Le menu de gauche a sept entrées, identiques sur le serveur et sur la console.

| Menu | Onglets |
|---|---|
| **Accueil** | État du cluster en une phrase, courbe, derniers événements, répartition des données |
| **Membres** | Liste, Liaisons, Flux, Consensus, et sur la console Redémarrage et Nœuds autorisés |
| **Partitions** | Grille, Équilibre, Transferts |
| **Données** | Maps, Fichiers, et sur la console Structures |
| **Calculs** | Exécutions, Tâches, Lots, et sur la console Lancer et Applications |
| **Workflows** | Exécutions de chaque fichier, puis graphe, chronologie et fichier de l’une d’elles |
| **Journal** | Événements observés, avec recherche et export, et sur la console Journaux des membres |

Dans **Membres**, cliquez sur un membre pour ouvrir son volet : **Résumé**, **Ressources**,
**Copies** et, sur la console, **Maintenance**. **Copies** montre où sont ses copies de secours ;
**Ses partitions** limite la grille à celles dont il héberge le primaire ou une copie.
Fermez le volet avec la croix ou Échap. **Ctrl K** ou **⌘ K** permet de chercher une page,
un membre, une map applicative ou une partition, par exemple `#270`.

La version au pied du menu ouvre **À propos** : l’édition, la date de construction, la version de Java, le système
et le cluster, avec un bouton qui les copie, par exemple pour une demande d’aide. Sur un téléphone, ouvrez-la par la recherche.

Le bouton **En direct** suspend ou reprend le rafraîchissement toutes les deux secondes.
Le mode clair ou sombre suit celui du système jusqu’au premier choix en bas du menu.
Le graphique affiche jusqu’à 10 minutes, 1 heure ou 24 heures de mesures recueillies
dans cet onglet. À la réouverture, la page récupère aussi les 720 derniers relevés
du service web (environ une heure) et jusqu’à 500 événements dans **Journal**.
Le [guide de l’historique](../guides/incidents.fr.md) précise le périmètre et les interruptions.

- **Lectures et écritures** donnent le débit, les erreurs par seconde et les
  latences p50, p95 et p99 des maps sur 30 secondes. Le lien au-dessus de la courbe choisit
  **Java + HTTP**, **Java direct** ou **HTTP**, puis le cluster ou un membre appelant.
  Le [guide de mesure](../guides/observatory-http.fr.md) explique la couverture,
  les estimations de latence et la série historique **HTTP du service**.
- **Mémoire JVM** donne le tas utilisé. Le CPU du processus est rapporté au nombre de
  processeurs disponibles. Le graphique reste local. Le volet du membre donne les
  [mesures de la JVM sélectionnée](../guides/observatory-jvm.fr.md), même distante.
  Un tiret indique une valeur indisponible.
- **Transferts en cours** compte les copies en cours de transfert vues par le nœud.
  `SAFE` décrit la redondance des données, indépendamment de la latence des lectures.

Dans **Membres**, le type suit l’adresse : c’est le lanceur annoncé par l’attribut `legio.type`
(`Server` ou `Console`). La valeur par défaut `Embedded` désigne une application embarquée
ou un ancien membre qui ne publie pas cet attribut. Le type est indicatif et ne confère
aucun droit. Le rôle, à côté, indique si le membre héberge des données (`données` ou `lite`).
Avec quatre serveurs et une console sans option, vous verrez quatre serveurs de données
et une console lite. Ouvrir Observatory dans un navigateur ne crée aucun membre.

Dans **Membres**, **Ouvrir** affiche la même page sur un autre membre. Dans **Liaisons**,
cliquez sur son adresse. Le serveur propose aussi un sélecteur en haut du menu.
Le nœud courant porte la mention « ce nœud ». Les membres morts ou partis n’ont pas de lien.

- `legio-server` publie son adresse web dans l’attribut `http.url` une fois le port HTTP lié.
  Il utilise son adresse annoncée (`LEGIO_PUBLIC_ADDRESS` ou détectée) et le port réellement pris,
  ou `LEGIO_HTTP_ADVERTISE` derrière un proxy, un NAT ou dans Kubernetes.
  Un serveur dont l’API écoute sur la boucle locale ne donne aucune adresse aux membres des autres machines : son nom n’a pas de lien.
- [`legio-console --ui`](../../legio-console/README.fr.md#interface-web) publie l’adresse de sa page
  dans `legio.console.url`, sans jeton, même en mode lite. Ouvrez d’abord la session dans le
  même navigateur avec le lien de lancement. Sans `--ui`, le membre n’a pas de page web.

- **Membres** : état, partitions primaires, copies, entrées et volume. **Toutes les colonnes** ajoute
  le détail du stockage. Sous la liste : copies de secours, quorum (maps protégées par `minClusterSize`),
  placement et membres réservés.
- **Partitions** : grille des 271 partitions colorées par primaire, en transfert hachurées, copies
  manquantes encadrées de rouge. Un clic donne le primaire et les copies. La case **Numéros** affiche
  le numéro de chaque partition. L’onglet **Équilibre**
  [compare le nombre de primaires, le volume et l’activité](../guides/observatory-partitions.fr.md)
  et donne accès aux partitions les plus chargées.
- **Maps** : entrées, taille, statistiques (lectures, écritures, expirations, évictions), entrées
  triées par clé avec filtre et pages de 50, lecture d'une clé (`string`, `long`, `int`, `uuid`).
  Les valeurs sont rendues depuis leur forme stockée, sans les classes de l'application :
  `Order[id=42, city="Lyon", lines=[Line[sku="A-1", quantity=2]]]`. Une map chiffrée côté client est
  marquée « chiffré » : sans ses clés, le nœud ne montre ni les valeurs ni les clés (des HMAC).
- **Fichiers** : arborescences de `LegioFiles.on(legio, nom)`, répertoires, téléchargement.
- **Calculs** : les jobs en cours et ceux terminés depuis moins de 10 minutes. Sélectionnez
  une étape dans le graphe pour consulter les relances et accéder aux partitions lentes.
  L’onglet **Lots** montre, pour chaque lot durable, [ce qui est enregistré et ce qu’un arrêt coûterait](../../legio-batch/README.fr.md#suivre-un-lot-et-mesurer-le-risque).
- **Workflows** : [le graphe, la chronologie et les attentes de chaque workflow](../guides/workflows.fr.md#voir-lexécution),
  et [le fichier](../guides/workflow-files.fr.md#revoir-le-fichier-dans-la-page-web) de ceux qui en ont un.

Dans **Membres → Flux**, saisissez le nom d’une map, le type et la clé, puis cliquez sur
**Suivre**. Le schéma indique la partition, le primaire et les secours prévus. Lancez une
lecture ou une écriture depuis une autre console pour voir les compteurs évoluer. En cas de
changement de primaire, le diagramme TCP suit le nouveau membre. Ses débits incluent tout
le trafic mesuré entre les membres. [Essayer le suivi et interpréter les mesures](../guides/observatory-flux.fr.md).

Dans **Membres → Liaisons**, le nœud qui sert la page voit les autres membres par
groupes de huit. Chaque fiche donne le rôle, l’état SWIM et, si déclarés, la zone, le rack et
l’hôte. Pour chaque paire primaire/secours, « ici » compte les partitions dont le nœud local
héberge le secours et « chez ce pair » celles dont il est primaire. Ce décompte décrit le
placement prévu. L’onglet **Partitions** indique si une copie est encore en cours de synchronisation.

Les pointillés gris indiquent que le nœud connaît le pair. **Tester les liaisons** lance un
[ping direct par pair affiché](../../legio-server/README.fr.md#diagnostic-réseau) en état `ALIVE` ou
`SUSPECT`. Un trait vert indique une réponse, un trait rouge discontinu un échec du test.
La durée mesure l’aller-retour depuis le nœud, traitement compris. L’heure de départ et les
résultats restent visibles une minute. Le rafraîchissement ne relance aucun test. Pour tester
le sens inverse, ouvrez la console du pair via son adresse et relancez le test depuis ce membre.

Ici, un des serveurs est figé : son ping échoue alors que les autres membres répondent.

![Des pings réussis et un échec depuis le même nœud](../images/console-network.png)

![Primaire et copie de la partition sélectionnée](../images/observatory-partitions.jpg)

Démo : `./gradlew demo -Pdemo=web-console -Pserve=600` (trois membres, des commandes, une map
chiffrée et des fichiers ; la console reste ouverte 600 s, son adresse est affichée). Pour un outil
local ou une démo, `HttpApi.local(legio)` (module `legio-server`) sert la même API et la même console
sur la boucle locale, sans authentification.

Sur `legio-server`, utilisez `https://` lorsque TLS est actif. Si les droits HTTP sont actifs
(`LEGIO_HTTP_TOKEN` ou `LEGIO_HTTP_CLIENTS`), la console (`/` et `/ui/`) et les routes globales
(`/info`, `/members`, `/metrics`, `/cluster/state`, `/cluster/persistence`, `/api/files`, `/api/network`, `/api/observatory`, `/api/datasets`, `/applications`) exigent le jeton
opérateur dans l’en-tête `Authorization: Bearer <jeton>` (pour `/metrics`, le droit `metrics` suffit) ; les sondes `/health/…` restent ouvertes.
`/api/maps`, que la console appelle pour la page **Données**, suit les droits par map de l'identité : un
client de `LEGIO_HTTP_CLIENTS` y voit ses maps, mais la console elle-même lui répond 403.
La console ne propose pas de formulaire de connexion. Il faut donc fournir cet en-tête à chaque
requête, par exemple via un proxy qui authentifie lui-même les utilisateurs.

API JSON (en lecture seule, utilisable par des outils ; erreurs en `{"error":"..."}`) :

| Route | Réponse |
|---|---|
| `GET /info` | État du cluster : membres, partitions, transferts, maps (voir [État du cluster](cluster.fr.md#état-du-cluster)). Interroge chaque membre de données |
| `GET /info?shared=true` | Pour une page qui se rafraîchit : le même état sans `maps`, compressé si le client accepte gzip, avec `ageMillis` (voir plus bas) |
| `GET /api/maps` | `{"complete":true,"maps":[{"name":"orders","entries":1010,"bytes":96973,"system":false}]}` ; `system` pour les maps internes `__legio…` |
| `GET /api/maps/<map>` | `{"name":"orders","stats":{"entries":…,"backupEntries":…,"memoryBytes":…,"hits":…,"misses":…,"hitRatio":…,"puts":…,"removals":…,"expirations":…,"evictions":…}}` |
| `GET /api/maps/<map>/entries?offset=0&limit=50&q=texte&cursor=…` | Page d'entrées prises dans l'ordre de lecture de la map (partition, puis clé stockée) et triées par clé dans la page, `q` filtre les clés qui le contiennent : `{"total":1010,"matched":1010,"offset":0,"limit":50,"encrypted":false,"next":"AAAAAwE…","entries":[{"key":"\"A-42\"","value":"Order[…]","keyBytes":6,"valueBytes":40,"encrypted":false,"error":null,"truncated":false}]}` ; `matched` vaut `null` avec `q` si la requête utilise un curseur ou si la lecture n’atteint pas la fin de la map ; `next`, à repasser en `cursor`, donne la page suivante (`null` à la fin) ; `limit` ≤ 500, texte coupé à 2 000 caractères |
| `GET /api/maps/<map>/entry?key=A-42&type=string` | Une entrée, lue sur son primaire (compte comme une lecture), ou 404 ; `type` : `string`, `long`, `int`, `uuid` |
| `GET /api/files` | `{"trees":["docs"]}` |
| `GET /api/datasets/jobs` | `{"jobs":[{"id":"…","submitter":"<uuid>","coordinator":"<uuid>","status":"RUNNING","submitted":"2026-12-21T10:15:30.123Z","updated":"…","done":6,"tasks":10,"error":null,"stages":[{"id":0,"description":"6 slices → shuffle 0 (hash, 4 partitions)","partitions":6,"tasks":6,"done":6,"doneBy":[{"uuid":"…","host":"10.0.0.11","port":5701,"tasks":3}]}]}]}` ; `datasets.jobs()`, les plus récents d'abord |
| `GET /api/files/<arbre>?path=rapports/2026` | `{"tree":"docs","path":"rapports/2026","entries":[{"name":"q4.pdf","path":"rapports/2026/q4.pdf","directory":false,"size":18342,"modified":"2026-12-20T10:15:30Z"}]}` |
| `GET /api/files/<arbre>/download?path=rapports/2026/q4.pdf` | Le fichier, en flux |
| `GET /api/files/<arbre>/stats` | `{"tree":"docs","stats":{"fileBlocks":9,"storedBlocks":4,"sharedBlocks":3,"pendingGenerations":0,"deduplicationRatio":2.25}}` ([statistiques des blocs](files.fr.md#statistiques-des-blocs)) |

Avec `shared=true`, `/info` et `/api/maps` répondent à partir d'un seul relevé du cluster, partagé par toutes ces requêtes :
celui en cours, ou le dernier s'il a commencé il y a au plus 1,5 seconde. Dix pages ouvertes ne coûtent alors pas plus au
cluster qu'une ou deux. Dans `/info`, `ageMillis` dit depuis combien de temps les membres ont été interrogés. Chaque appelant ne reçoit toujours que les maps qu'il peut lire. Sans
`shared=true`, les membres sont interrogés à chaque requête : utilisez cette forme dans un script qui décide selon la
réponse, par exemple du prochain redémarrage.

Une page d'entrées lit la map page par page, jamais entière : elle lit les entrées qu'elle saute
(`offset`) et celles qu'elle rend. Pour aller loin dans une grosse map, repassez `next` en
`cursor` plutôt qu'un grand `offset` ; un filtre qui retient peu d'entrées peut lire loin.
