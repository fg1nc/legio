# legio-metrics

Les mesures locales d'un nœud sont disponibles par JMX et au format texte Prometheus, avec le JDK
seul. Chaque lecture reste locale et n'expose ni nom de map ni clé. Les mesures TCP supplémentaires
sont disponibles en Java et dans Prometheus.

- **Dépend de** : [`legio-core`](../legio-core/README.md) (exposé en `api`) et `java.management`.
  Aucune bibliothèque externe. Module `io.fginc.legio.metrics`.
- **Déjà branché dans [`legio-server`](../legio-server/README.md)** : `GET /metrics` (jeton opérateur
  si l'authentification est active) et le MXBean, sauf `LEGIO_JMX=false`.

## Sonde JVM

Pour répondre à [`LegioNode.jvmInfo`](../docs/guides/observatory-jvm.md), ajoutez
`runtimeOnly("io.fginc.legio:legio-metrics:$legioVersion")` au membre interrogé.
La sonde fonctionne sans serveur HTTP et sans enregistrement du MXBean.
Le premier appel crée la sonde. Les appels suivants sur le même membre et la même
génération réutilisent son relevé pendant une seconde.

## Utilisation

Utilisez la [version du cluster](../REFERENCE.md#dépendance-gradle-et-publication).

```kotlin
dependencies { implementation("io.fginc.legio:legio-metrics:$legioVersion") }
```

```java
LegioNode legio = LegioNode.start();
var metrics = new NodeMetrics(legio);
String texte = metrics.prometheus();                // à servir sur votre propre route /metrics
List<NodeMetrics.Measure> mesures = metrics.measures(); // les mêmes séries, pour un autre envoi
NodeMetrics.Snapshot s = metrics.snapshot();        // record : ready, aliveMembers, entries, bytes…

try (NodeMetrics.Registration jmx = metrics.register()) {   // MXBean io.fginc.legio:type=Node,id="<uuid>"
    // …
}                                                    // fermez-le avant d'arrêter le nœud
```

`register()` enregistre le MXBean sur le serveur MBean de la JVM (attribut composite `Snapshot`, lisible
dans JConsole) et n'ouvre aucun port JMX distant. `Registration.close()` est idempotent et lève
`JMException`.

| Jauges Prometheus | Portée |
|---|---|
| `legio_ready` | nœud prêt (1) ou non (0) |
| `legio_members_alive`, `legio_members_suspect` | membres vus par ce nœud |
| `legio_partitions_at_risk`, `legio_migrations` | partitions à risque et transferts vus par ce nœud |
| `legio_file_blocks_at_risk` | blocs de fichiers sans toutes leurs copies, dans les partitions primaires de ce nœud : à additionner sur les nœuds |
| `legio_primary_partitions`, `legio_backup_partitions` | partitions détenues localement |
| `legio_primary_entries`, `legio_backup_entries` | entrées locales |
| `legio_primary_bytes`, `legio_backup_bytes` | octets des clés et valeurs sérialisées locales |
| `legio_file_blocks`, `legio_file_block_bytes` | blocs des fichiers gardés par ce nœud et leurs octets |
| `legio_placement_topology_aware` | 1 quand le placement des copies suit la topologie (zone, hôte) de tous les membres de données |
| `legio_placement_degraded_partitions` | partitions dont deux copies partagent un hôte, un rack ou une zone : pas assez de zones ou d'hôtes |
| `legio_placement_undeclared_members` | membres de données sans topologie alors que d'autres en déclarent une : la topologie est ignorée |
| `legio_topology_zones`, `legio_topology_hosts` | zones et hôtes distincts des membres de données |
| `legio_batch_…`, `legio_voters_absent` | [lots et votants](../docs/reference/observability.md#métriques-et-traces), sur les nœuds qui ont le service des lots |

Un module facultatif ajoute ses mesures en fournissant un `MeasureSource`, trouvé par `ServiceLoader`.

Pour le nombre total d'entrées d'un cluster : `sum(legio_primary_entries)` sur ses nœuds.

## Diagnostiquer les échanges TCP

`Legio.tcpStats()` donne un `Optional<TcpStats>` pour le transport TCP intégré, avec ou sans TLS.
Les cinq séries de `GET /metrics` agrègent toutes les connexions du membre, sans étiquette de pair,
adresse ni contenu des requêtes. Avec un autre transport, le résultat Java est vide et ces séries
sont absentes. Le MXBean et `NodeMetrics.Snapshot` conservent leurs attributs existants.

| Série | Mesure locale |
| --- | --- |
| `legio_tcp_queued_bytes` | Jauge des octets de trames en attente d'envoi, requêtes et réponses avec en-têtes. Exclut le lot en cours d'écriture, les tampons réseau et les producteurs qui attendent une place. |
| `legio_tcp_stalled_write_closures_total` | Connexions fermées par le membre après une écriture sans progrès pendant le délai configuré. Une fermeture compte une fois, quel que soit le nombre de requêtes en échec. |
| `legio_tcp_reconnects_total` | Connexions sortantes réussies vers une adresse parmi les 1 024 dernières adresses distinctes déjà jointes. Une première connexion, un échec ou une adresse sortie de cet historique ne comptent pas. |
| `legio_tcp_responses_total` | Requêtes TCP sortantes ayant reçu une réponse complète, y compris les réponses contenant une erreur applicative. Les échecs du transport et les réponses tardives après expiration sont exclus. |
| `legio_tcp_request_seconds_total` | Durée cumulée de ces allers-retours en secondes (`requestNanos()` en nanosecondes en Java). Inclut l'attente de place, la file, le réseau et le traitement distant. Exclut l'ouverture de la connexion et les traitements locaux après réception. |

Les compteurs repartent de zéro au redémarrage du membre. Pour calculer la latence moyenne en
secondes sur cinq minutes par cible Prometheus ayant reçu des réponses, utiliser

```promql
rate(legio_tcp_request_seconds_total[5m]) / rate(legio_tcp_responses_total[5m])
```

Une file qui grossit en même temps que la latence signale que les envois prennent du retard.
Surveiller aussi les fermetures et les reconnexions. Une file vide à la collecte peut masquer
une écriture déjà bloquée dans le lot en cours. Si la latence monte seule, vérifier notamment
les temps de traitement du membre distant. Sans réponse sur la période, le ratio est indéfini.

## Suivre les certificats

Présentes seulement si le membre utilise TLS, pour ses liaisons ou pour l'API HTTPS de `legio-server`. En Java,
`tlsStatus()` donne les mêmes valeurs et la raison d'un refus.

| Série | Mesure locale |
| --- | --- |
| `legio_tls_certificate_expiry_timestamp_seconds` | Date d'expiration du certificat en service, en secondes depuis 1970. Avec deux magasins, la plus proche |
| `legio_tls_reloads_total` | Remplacements mis en service depuis le démarrage |
| `legio_tls_reload_failures_total` | Remplacements refusés. Une même cause qui dure compte une fois |
| `legio_tls_reload_failing` | 1 tant que les fichiers en place sont refusés et que l'ancien certificat sert encore |

Deux alertes utiles : `legio_tls_reload_failing == 1`, et
`legio_tls_certificate_expiry_timestamp_seconds - time() < 14 * 86400`.
[Renouveler les certificats](../docs/reference/security.md#renouveler-les-certificats) décrit la marche à suivre.

## Configuration

Aucune : le module n'a ni variable ni propriété. Seul `legio-server` lit `LEGIO_JMX` (voir son README).

## Voir aussi

[Référence](../docs/reference/observability.md#métriques-et-traces) · [ARCHITECTURE.md](../ARCHITECTURE.md) (Modules) ·
démo `metrics` de [`legio-examples`](../legio-examples/README.md) : `./gradlew demo -Pdemo=metrics`.
Traces des opérations : [`legio-otel`](../legio-otel/README.md).
