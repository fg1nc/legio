<!-- À garder synchronisé avec README.md. -->

# legio-otlp

[English](README.md)

Envoie les logs, les métriques et les traces de [`legio-server`](../legio-server/README.fr.md) par OTLP, le protocole
d'OpenTelemetry : vers Loki, Prometheus et Tempo (pour les lire dans Grafana), un collecteur OpenTelemetry ou Grafana Alloy.

- **Dépend de** : [`legio-core`](../legio-core/README.fr.md), [`legio-metrics`](../legio-metrics/README.fr.md),
  [`legio-otel`](../legio-otel/README.fr.md), [`legio-reports`](../legio-reports/README.fr.md),
  Logback et le SDK OpenTelemetry (1.69.1), avec le client HTTP du JDK. Environ 1,5 Mo. Module `io.fginc.legio.otlp`.
- **Inactif par défaut** : rien n'est envoyé tant qu'aucune destination n'est donnée.
- **Déjà dans l'image Docker** de `legio-server`, pas dans son archive.

## Utilisation

```bash
export OTEL_EXPORTER_OTLP_ENDPOINT=http://loki:3100/otlp                                      # logs
export OTEL_EXPORTER_OTLP_METRICS_ENDPOINT=http://prometheus:9090/api/v1/otlp/v1/metrics      # métriques
export OTEL_EXPORTER_OTLP_TRACES_ENDPOINT=http://tempo:4318/v1/traces                         # traces
```

Hors Docker, copiez d'abord les jars dans le dossier `drivers` du serveur, à côté de `lib` :

```bash
./gradlew :legio-otlp:driversArchive     # legio-otlp/build/distributions/legio-otlp-<version>-drivers.zip
```

Dans Grafana : [les logs](../docs/guides/logs-grafana.fr.md), [les métriques](../docs/guides/metrics-grafana.fr.md) et
[les traces](../docs/guides/traces-grafana.fr.md), avec un exemple complet et un tableau de bord.

## Les logs

Les lignes écrites sur la sortie d'erreur, au même niveau (`INFO` par défaut). La sortie d'erreur ne change pas.

| Attribut | Valeur |
|---|---|
| `service.name` | `legio-server`, sauf `OTEL_SERVICE_NAME` |
| `service.namespace`, `legio.cluster` | nom du cluster |
| `service.instance.id` | identifiant du membre |
| `service.version` | version de Legio |
| `legio.domain` | partie de Legio qui parle : `partition`, `cluster`, `stream`, `server`… |
| `thread.name` | thread |
| `exception.type`, `exception.message`, `exception.stacktrace` | erreur jointe |

Une ligne écrite pendant une opération de map, ou une requête HTTP qui a une trace, porte l'identifiant de cette trace.

Les lignes écrites avant que le membre soit prêt sont gardées, puis envoyées avec son identité. Un démarrage
raté est envoyé aussi.

## Les métriques

Les mesures de `GET /metrics`, lues au même endroit ([`NodeMetrics`](../legio-metrics/README.fr.md)), une fois par minute.
`/metrics` et JMX ne changent pas. Aucune clé, valeur ni nom de map n'est envoyé.

| `/metrics` et Prometheus | OTLP |
|---|---|
| `legio_primary_entries` | `legio.primary_entries` |
| `legio_primary_bytes` | `legio.primary_bytes`, unité `By` |
| `legio_tcp_request_seconds_total` | `legio.tcp_request_seconds`, unité `s`, somme croissante |

Prometheus rétablit lui-même les noms de la première colonne. Les compteurs sont toujours cumulés depuis le démarrage :
`OTEL_EXPORTER_OTLP_METRICS_TEMPORALITY_PREFERENCE` est sans effet. Ceux de la JVM (`legio.jvm_…`) partent du démarrage du
processus Java, les autres de celui du membre. Le cluster, le membre et la version sont décrits par les mêmes
attributs `service.*` et `legio.cluster` que les logs.

**Les métriques se demandent explicitement**, contrairement à l'usage d'OpenTelemetry : `OTEL_EXPORTER_OTLP_ENDPOINT`
seule ne les envoie pas, car elle désigne souvent Loki, qui les refuserait.

## Les traces

Un span `legio.map.<Opération>` par opération sur une clé lancée par ce membre, reprises comprises
([`legio-otel`](../legio-otel/README.fr.md)). Il porte les mêmes attributs `service.*` et `legio.cluster` que les logs. Un
échec le marque `ERROR`. Aucune clé, valeur ni nom de map n'est envoyé.

**Les traces se demandent explicitement**, comme les métriques. Par défaut, une opération sur cent est envoyée.

Une requête HTTP reçue avec un en-tête `traceparent` rattache ses opérations à la trace de l'appelant, dont elle suit
la décision : toutes envoyées s'il est échantillonné, aucune sinon. Quand l'API demande un jeton, l'en-tête n'est lu
qu'une fois l'appelant autorisé.

### Coût des traces

Temps ajouté à l'appelant, sur l'opération la plus courte qui soit : une valeur de 100 octets dans la mémoire du même
membre, un seul thread, sur un Mac.

| Traces | `get` | `set` |
|---|---|---|
| désactivées | 249 ns | 349 ns |
| 1 % (défaut) | 317 ns | 396 ns |
| toutes | 404 ns | 522 ns |

Une opération qui passe par le réseau dure bien plus longtemps, pour le même ajout. Avec toutes les traces, ce débit
dépasse ce que la file accepte : une partie est perdue, et le temps d'envoi, sur un autre thread, n'est pas compté.
Pour refaire la mesure : `./gradlew :legio-bench:jmh --args="Tracing"`.

## Configuration

Les variables [standard d'OpenTelemetry](https://opentelemetry.io/docs/specs/otel/configuration/sdk-environment-variables/), par exemple :

| Variable | Rôle |
|---|---|
| `OTEL_EXPORTER_OTLP_ENDPOINT` | destination ; `/v1/logs`, `/v1/metrics` ou `/v1/traces` y est ajouté |
| `OTEL_EXPORTER_OTLP_LOGS_ENDPOINT` | destination des logs seuls, adresse complète |
| `OTEL_EXPORTER_OTLP_METRICS_ENDPOINT` | destination des métriques seules, adresse complète ; active leur envoi |
| `OTEL_EXPORTER_OTLP_TRACES_ENDPOINT` | destination des traces seules, adresse complète ; active leur envoi |
| `OTEL_EXPORTER_OTLP_HEADERS` | en-têtes, par exemple `Authorization=Bearer%20<jeton>` |
| `OTEL_EXPORTER_OTLP_CERTIFICATE` | certificat PEM de confiance pour HTTPS |
| `OTEL_LOGS_EXPORTER` | `none` désactive l'envoi des logs ; `otlp` seul vise `http://localhost:4318` |
| `OTEL_METRICS_EXPORTER` | `otlp` active l'envoi des métriques, `none` le désactive |
| `OTEL_TRACES_EXPORTER` | `otlp` active l'envoi des traces, `none` le désactive |
| `OTEL_TRACES_SAMPLER` | choix des opérations envoyées, `parentbased_traceidratio` par défaut ; `always_on` les envoie toutes |
| `OTEL_TRACES_SAMPLER_ARG` | part envoyée, de 0 à 1 ; 0.01 par défaut si `OTEL_TRACES_SAMPLER` n'est pas définie, 1 sinon |
| `OTEL_METRIC_EXPORT_INTERVAL` | millisecondes entre deux envois des métriques, 60 000 par défaut |
| `OTEL_RESOURCE_ATTRIBUTES` | attributs en plus ou à remplacer, `nom=valeur,…` |
| `OTEL_BLRP_MAX_QUEUE_SIZE` | lignes en attente au plus, 2 048 par défaut |
| `OTEL_BSP_MAX_QUEUE_SIZE` | spans en attente au plus, 2 048 par défaut |

Seul le protocole `http/protobuf` est pris en charge, pas gRPC (port 4317).

## Limites

- **L'envoi ne ralentit pas le membre.** Quand la file est pleine ou la destination en panne, les lignes sont perdues.
  Un avertissement le signale une fois, puis une ligne donne le nombre de pertes à la reprise. La sortie d'erreur garde tout.
- Une mesure qui n'a pas pu partir manque dans la courbe ; les compteurs, eux, ne perdent rien.
- Les spans perdus parce que leur file est pleine ne sont pas comptés. Une destination en panne est signalée une fois.
- Les opérations du démarrage du membre ne sont pas tracées. Un span s'arrête au membre appelant : la trace ne continue
  pas sur les autres. Les jobs de dataset et de streaming n'ont pas de trace.
- Un arrêt brutal (`kill -9`) perd les lignes de la dernière seconde. Un arrêt normal attend l'envoi 5 secondes au plus.
- Un mauvais réglage n'empêche pas le membre de démarrer : `Telemetry not started` en donne la raison.
- N'utilisez pas en même temps l'agent Java d'OpenTelemetry : les logs arriveraient deux fois.
- Les logs peuvent citer des noms de maps ou des adresses. Utilisez HTTPS hors d'un réseau de confiance.


### Essai avec l’agent Java seul

Lors d’un essai antérieur à la bêta publique, avec `legio-server` sous JDK 25 et sans module
`legio-otlp`, l’agent Java
OpenTelemetry 2.34.0 a transmis la ligne de démarrage Logback à un récepteur HTTP local.
Pour reproduire cet essai avec un collecteur à l’écoute sur le port 4318, lancer le serveur
avec `JAVA_TOOL_OPTIONS=-javaagent:/chemin/opentelemetry-javaagent.jar`,
`OTEL_LOGS_EXPORTER=otlp`, `OTEL_EXPORTER_OTLP_PROTOCOL=http/protobuf`,
`OTEL_EXPORTER_OTLP_ENDPOINT=http://127.0.0.1:4318` et `OTEL_SERVICE_NAME=legio-server`.
Les trois envois reçus sur `/v1/logs` contenaient les attributs de service, dont
`service.instance.id`, sans `legio.cluster` ni `legio.domain`. L’intégration native connaît
le membre après son entrée dans le cluster et conserve le contexte de trace de chaque événement,
y compris pour les lignes en attente au démarrage. Le domaine `external` désigne les autres bibliothèques.
