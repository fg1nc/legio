[Guide de Legio](../README.fr.md) · [English](logs-grafana.md)

<!-- À garder synchronisé avec logs-grafana.md. -->

# Lire les logs dans Grafana

`legio-server` envoie ses logs par OTLP. Grafana les affiche, mais ne les stocke pas : il faut Loki 3 ou plus
récent, qui reçoit OTLP directement. Pour les métriques, voir [Suivre les métriques](metrics-grafana.fr.md).
L'[exemple complet](traces-grafana.fr.md#essayer-avec-docker) réunit logs, métriques et traces.

## Essayer avec Docker

Construisez l'image avec `./gradlew :legio-server:jibDockerBuild`, puis enregistrez ce fichier sous `compose.yaml` :

```yaml
services:
  loki:
    image: grafana/loki:3.7.11
  grafana:
    image: grafana/grafana
    ports: ["127.0.0.1:3000:3000"]
  legio:
    image: legio-server
    environment:
      LEGIO_CLUSTER_NAME: roma
      OTEL_EXPORTER_OTLP_ENDPOINT: http://loki:3100/otlp
```

Après `docker compose up`, ouvrez Grafana sur `http://localhost:3000`, ajoutez une source de données Loki à
l'adresse `http://loki:3100`, puis ouvrez **Explore**.

## Avec un Grafana existant

Donnez à chaque `legio-server` l'adresse de votre Loki :

```bash
export OTEL_EXPORTER_OTLP_ENDPOINT=https://loki.exemple.org/otlp
export OTEL_EXPORTER_OTLP_HEADERS="Authorization=Bearer%20<jeton>"
```

L'image Docker contient déjà le module. Pour une installation sans Docker, ajoutez les jars de
[`legio-otlp`](../../legio-otlp/README.fr.md#utilisation) au dossier `drivers`. Avec le
[chart Helm](../../charts/legio/README.fr.md), passez ces variables par `extraEnv`, et le jeton depuis un `Secret`.

## Chercher

Loki remplace les points des noms d'attributs par `_`.

```logql
{service_name="legio-server"}                                              # tout
{service_namespace="roma"} | severity_text=~"WARN|ERROR"                   # problèmes d'un cluster
{service_name="legio-server"} | legio_domain="partition"                   # un domaine
{service_name="legio-server"} | exception_type != ""                       # lignes avec une erreur
sum by (service_instance_id) (count_over_time({service_name="legio-server"} | severity_text="ERROR" [5m]))
```

## Rien n'arrive

- `Telemetry not started` dans la sortie d'erreur : la suite de la ligne donne le réglage en cause.
- `Cannot send logs by OTLP` : `HTTP 401` désigne un jeton refusé, `HTTP 404` une adresse sans `/otlp`,
  `ConnectException` une destination injoignable.
- Aucun des deux : `OTEL_EXPORTER_OTLP_ENDPOINT` n'est pas lue, ou les jars ne sont pas dans `drivers`.
