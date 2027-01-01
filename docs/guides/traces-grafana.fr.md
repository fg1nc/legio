[Guide de Legio](../README.fr.md) · [English](traces-grafana.md)

<!-- À garder synchronisé avec traces-grafana.md. -->

# Suivre les traces dans Grafana

`legio-server` envoie un span par opération de map qu'il lance, par OTLP. Grafana les affiche depuis Tempo, à côté des
[logs](logs-grafana.fr.md) et des [métriques](metrics-grafana.fr.md).

## Essayer avec Docker

Trois membres, Grafana, Loki, Prometheus et Tempo, avec un tableau de bord prêt :

```bash
./gradlew :legio-server:jibDockerBuild
export LEGIO_CLUSTER_SECRET="$(openssl rand -base64 32)"
docker compose -f docker/compose.yaml -f docker/observability.yaml up -d
```

Ouvrez le tableau de bord **Legio** sur `http://localhost:3000` (`GRAFANA_PORT` change ce port). Il n'y a ni mot de
passe ni volume : ce fichier sert à essayer, pas à exploiter. Pour un Grafana existant, importez
[`legio.json`](../../docker/observability/grafana/dashboards/legio.json) et reprenez les
[sources de données](../../docker/observability/grafana/datasources/legio.yaml), dont il utilise les identifiants.

Lancez une opération dans une trace choisie :

```bash
NODE="localhost:$(docker compose -f docker/compose.yaml -f docker/observability.yaml port --index 1 node 8080 | cut -d: -f2)"
curl -X PUT --data world -H "traceparent: 00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01" "$NODE/maps/demo/hello"
```

Dans **Explore**, source Tempo, cherchez `0af7651916cd43dd8448eb211c80319c`. Une recherche par critères ne montre une
trace qu'au bout d'une minute environ.

## Avec un Tempo existant

```bash
export OTEL_EXPORTER_OTLP_TRACES_ENDPOINT=http://tempo:4318/v1/traces
```

L'image Docker contient déjà le module. Pour une installation sans Docker, ajoutez les jars de
[`legio-otlp`](../../legio-otlp/README.fr.md#utilisation) au dossier `drivers`.

## Choisir combien d'opérations envoyer

Par défaut, une opération sur cent. Une requête HTTP qui porte un en-tête `traceparent` suit la décision de son
appelant : toutes ses opérations sont envoyées s'il est échantillonné, aucune sinon.

```bash
export OTEL_TRACES_SAMPLER_ARG=0.001        # une sur mille, l'appelant décide toujours pour ses requêtes
export OTEL_TRACES_SAMPLER=always_on        # toutes, pour un essai
export OTEL_TRACES_SAMPLER=traceidratio OTEL_TRACES_SAMPLER_ARG=0.01     # sans écouter l'appelant
```

Le [coût mesuré](../../legio-otlp/README.fr.md#coût-des-traces) reste sous le dixième de microseconde par opération avec
le réglage par défaut.

## Chercher

```traceql
{resource.service.namespace="roma"}                           # opérations d'un cluster
{resource.service.namespace="roma" && status=error}           # opérations en échec
{name="legio.map.Get" && duration>50ms}                       # lectures lentes
```

Depuis une trace, Grafana ouvre les logs du même membre au même moment. Une ligne de log écrite pendant une
opération porte `trace_id` et mène à sa trace.

## Rien n'arrive

- `Telemetry not started` dans la sortie d'erreur : la suite de la ligne donne le réglage en cause.
- `Cannot send traces by OTLP` : `HTTP 404` désigne une mauvaise adresse, `ConnectException` une destination
  injoignable.
- Aucun des deux : `OTEL_EXPORTER_OTLP_ENDPOINT` seule n'envoie que les logs, ajoutez `OTEL_TRACES_EXPORTER=otlp`.
  Avec une opération sur cent, il faut aussi assez de trafic.
