[Guide de Legio](../README.fr.md) · [English](metrics-grafana.md)

<!-- À garder synchronisé avec metrics-grafana.md. -->

# Suivre les métriques dans Grafana

Deux chemins mènent les mesures d'un `legio-server` à Prometheus, puis à Grafana. **Choisissez-en un seul**, sinon
chaque valeur compte deux fois dans les sommes.

| Chemin | À choisir quand |
|---|---|
| Prometheus lit `GET /metrics` sur chaque nœud ([mode d'emploi](../reference/observability.fr.md#métriques-et-traces)) | Prometheus peut joindre les nœuds |
| Chaque nœud envoie ses mesures par OTLP, décrit ici | les nœuds sont derrière un pare-feu, ou un collecteur OpenTelemetry existe déjà |

Les noms et les valeurs sont les mêmes des deux côtés.
Un collecteur qui lit lui-même `GET /metrics` peut aussi
[reconnaître le membre et ses redémarrages](../reference/observability.fr.md#identifier-le-processus-qui-a-répondu) dans les en-têtes de la réponse.

Pour essayer avec un tableau de bord prêt, voir [l'exemple complet](traces-grafana.fr.md#essayer-avec-docker).

## Autoriser Prometheus à lire les métriques

Sans jeton, `GET /metrics` n’est ouvert qu’à la machine du serveur, sauf si
[`LEGIO_HTTP_BIND_ADDRESS`](../reference/configuration.fr.md#configuration) ouvre l’API.
Un Prometheus sur une autre machine a besoin d’un jeton. Avec des jetons, déclarez un client qui
a le seul droit `metrics` : il lit les métriques de chaque serveur et rien d'autre.

Mettez cette ligne, avec un jeton issu de `openssl rand -hex 32`, dans un fichier lu par tous les serveurs :

```text
prometheus:<METRICS_TOKEN>:metrics
```

```bash
export LEGIO_HTTP_CLIENTS_FILE=/etc/legio/secrets/http-clients
```

Écrivez ensuite le même jeton, seul, dans un fichier lisible seulement par Prometheus. Configurez une cible par membre, jamais un répartiteur de charge :

```yaml
scrape_configs:
  - job_name: legio
    scheme: https
    authorization:
      type: Bearer
      credentials_file: /etc/prometheus/secrets/legio-metrics-token
    tls_config:
      ca_file: /etc/prometheus/secrets/legio-ca.pem
    static_configs:
      - targets: ["node-1:8080", "node-2:8080", "node-3:8080"]
        labels:
          cluster: roma
```

Retirez `scheme` et `tls_config` si l'API est en HTTP, sur un réseau de confiance seulement : le jeton circule alors en clair.

| Réponse à `GET /metrics` | Signification |
|---|---|
| 200 | Le droit est en place |
| 401 | Jeton absent, inconnu, ou ajouté depuis le dernier démarrage de ce serveur |
| 403 | Jeton connu, sans le droit `metrics` |

Si ce client est le seul identifiant des serveurs, toute l'API exige désormais un jeton et personne n'a les droits d'opérateur.
[La référence](../reference/security.fr.md#sécurité) décrit ce cas, la rotation et le retrait du jeton.

## Envoyer par OTLP

Démarrez Prometheus 3 avec `--web.enable-otlp-receiver`, puis donnez son adresse à chaque nœud :

```bash
export OTEL_EXPORTER_OTLP_METRICS_ENDPOINT=http://prometheus:9090/api/v1/otlp/v1/metrics
```

Ce récepteur accepte tout sans mot de passe : gardez-le sur un réseau de confiance.

L'image Docker contient déjà le module. Pour une installation sans Docker, ajoutez les jars de
[`legio-otlp`](../../legio-otlp/README.fr.md#utilisation) au dossier `drivers`.

Avec un collecteur qui reçoit à la fois les logs et les métriques :

```bash
export OTEL_EXPORTER_OTLP_ENDPOINT=http://collecteur:4318
export OTEL_METRICS_EXPORTER=otlp
```

`OTEL_EXPORTER_OTLP_ENDPOINT` seule n'envoie que les [logs](logs-grafana.fr.md) : cette adresse désigne souvent Loki, qui
ne reçoit pas de métriques.

## Chercher

Prometheus range le cluster dans `job` et le membre dans `instance`.

```promql
legio_ready{job="roma/legio-server"}                                   # membres prêts du cluster roma
sum by (job) (legio_primary_entries)                                   # entrées de chaque cluster
rate(legio_tcp_request_seconds_total[5m]) / rate(legio_tcp_responses_total[5m])
rate(legio_jvm_cpu_seconds_total[5m])                                  # processeurs occupés par chaque membre
```

Les séries `legio_jvm_…` portent sur tout un processus : [ne les additionnez pas](../reference/observability.fr.md#ressources-de-la-jvm) quand
plusieurs membres partagent une JVM.

Un membre arrêté n'envoie plus rien et ses séries disparaissent au bout de cinq minutes. Avec OTLP, il n'y a pas de
série `up` : surveillez plutôt `legio_members_alive` sur les autres membres.

## Surveiller les lots durables

Deux situations méritent une alerte : les [lots durables](../../legio-batch/README.fr.md#suivre-un-lot-et-mesurer-le-risque)
n'ont plus de marge, ou un lot n'enregistre plus rien. Copiez ces règles dans un fichier cité par `rule_files` de Prometheus :

```yaml
groups:
  - name: legio-lots
    rules:
      - alert: LegioLotsSansMarge
        expr: min by (job) (legio_batch_spare_machines) <= 0
        for: 2m
        annotations:
          summary: "{{ $labels.job }} : une panne de plus mettrait les lots durables en attente"
      - alert: LegioLotBloque
        expr: max by (job) (legio_batch_idle_seconds) > 300
        annotations:
          summary: "{{ $labels.job }} : un lot n'a rien enregistré depuis cinq minutes"
```

| Alerte | Que faire |
|---|---|
| `LegioLotsSansMarge` | Ouvrir **Calculs → Lots** : la page nomme la machine absente. La redémarrer. Une valeur négative signifie que les lots attendent déjà |
| `LegioLotBloque` | Regarder d'abord la protection. Si elle est bonne, la fonction de calcul est lente ou bloquée : l'onglet **Tâches** montre sur quel membre |

Un enregistrement a lieu tous les 256 indices au plus. Si vos indices sont longs à calculer, remplacez 300 par une durée
supérieure à celle de 256 indices. N'ajoutez la première règle que sur un cluster qui lance des lots durables : elle suppose
qu'il en remplit les conditions, dont une machine déclarée par membre. Avec deux machines de données seulement, il n'y a jamais
de marge et elle reste allumée.

Le nom du lot n'est pas dans les métriques, pour ne pas créer une série par lot. Il se lit dans la console.

## Rien n'arrive

- `Telemetry not started` dans la sortie d'erreur : la suite de la ligne donne le réglage en cause.
- `Cannot send metrics by OTLP` : `HTTP 404` désigne une mauvaise adresse ou un Prometheus sans récepteur OTLP,
  `ConnectException` une destination injoignable.
- Aucun des deux : la première mesure part au bout d'une minute (`OTEL_METRIC_EXPORT_INTERVAL`).
