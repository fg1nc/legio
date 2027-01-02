<!-- À garder synchronisé avec README.md. -->

# Guide de Legio

Legio partage des données et exécute des calculs entre des processus Java. Pour votre premier essai, il vous faut Docker. Deux serveurs démarrent sur votre machine. Vous écrivez une valeur sur l’un, vous la lisez sur l’autre et vous observez ce qui se passe quand un serveur s’arrête.

Ces guides et la référence par sujet sont aussi publiés sur **[docs.getlegio.dev](https://docs.getlegio.dev/)**.

[English](README.md) · **[Lancer un premier cluster →](guides/getting-started.fr.md)** · [Démarrage rapide](../README.fr.md) · [Référence du projet](REFERENCE.fr.md) · [Feuille de route](ROADMAP.fr.md) · [Exemples](examples/demos.fr.md) · [Contribuer](CONTRIBUTING.fr.md)

## Legio 0.11.0

Découvrez le [pilote JDBC](../legio-jdbc/README.fr.md), les [workflows en YAML](guides/workflow-files.fr.md)
et les points de sauvegarde des flux dans le [journal des versions](CHANGELOG.fr.md).

Pour [passer de la 0.10.0 à la 0.11.0](guides/upgrade.fr.md), prévoyez un arrêt complet du cluster.
Les deux versions ne peuvent pas fonctionner ensemble.

## Choisir un parcours

| Je veux… | Guide | Résultat à vérifier |
| --- | --- | --- |
| lancer un cluster et voir où va une clé | [Premier cluster](guides/getting-started.fr.md) | Le second serveur lit `monde` après l’arrêt du premier |
| partager une map entre deux membres | [Premiers pas avec Map](guides/getting-started-map.fr.md) | Le premier membre lit `SHIPPED` après la modification par le second |
| répartir un calcul entre deux membres | [Premiers pas avec Compute](guides/getting-started-compute.fr.md) | Le calcul de π par Monte-Carlo retrouve les 784 953 points du calcul séquentiel |
| savoir quels modules ajouter | [Choisir ses modules](guides/modules.fr.md) | Mon application n’embarque que les fonctions qu’elle utilise |
| savoir ce qui est gratuit, ce qui est payant, et le vérifier | [Legio Community](COMMUNITY.fr.md) | Le build passe depuis un dossier vierge, sans compte ni clé |
| décider quand accepter une écriture | [Données et cohérence](guides/data.fr.md) | Je sais combien de copies doivent répondre pendant une coupure |
| traiter des commandes en Java | [Calcul et streaming](guides/compute.fr.md) | Un Dataset compte deux commandes pour Paris et une pour Lyon |
| enchaîner des calculs jusqu’à un export | [Workflows](guides/workflows.fr.md) | Après l’arrêt de tous les membres, la table reçoit le rapport une seule fois |
| décrire un traitement sans écrire de Java | [Workflows en YAML](guides/workflow-files.fr.md) | Mon fichier lit un CSV et écrit les lignes que je veux garder |
| retrouver mes données après un arrêt complet | [Persistance et restauration](guides/persistence.fr.md) | Une cible vide relit la commande sauvegardée |
| tester la reprise avec des volumes | [Kubernetes](guides/kubernetes.fr.md) | Je retrouve les 40 commandes sur une installation vide après restauration |
| approuver ou retirer un membre | [Trusted Nodes](guides/trusted-nodes.fr.md) | Je peux isoler un poste puis le rétablir sur des liaisons mTLS |
| essayer un serveur HTTPS sur mon Mac | [Deux consoles et un serveur](guides/trusted-nodes.fr.md#deux-consoles-et-un-serveur-https-sur-un-mac) | Je relis par HTTPS une valeur écrite dans la console |
| comprendre une alerte | [Exploitation et diagnostic](guides/operations.fr.md) | Je peux distinguer un défaut de réplication, une reprise en attente et un refus d’écriture |
| suivre les métriques de tous les serveurs | [Métriques dans Grafana](guides/metrics-grafana.fr.md) | Je vois dans Grafana le nombre d’entrées de chaque cluster |
| suivre les logs de tous les serveurs | [Logs dans Grafana](guides/logs-grafana.fr.md) | Je filtre dans Grafana les erreurs d’un cluster |
| retirer un serveur | [Maintenance et redémarrage](guides/maintenance.fr.md) | Je peux transférer ses données, vérifier les confirmations et le réintégrer |
| passer à une nouvelle version | [Mise à jour](guides/upgrade.fr.md) | Tous les membres sont dans la nouvelle version et servent de nouveau les maps persistantes |

## Exemples

| Je veux… | Page | Résultat à vérifier |
| --- | --- | --- |
| voir une fonction tourner | [Lancer les démos](examples/demos.fr.md) ([English](examples/demos.md)) | La galerie lance une démo et affiche sa sortie |
| montrer Legio à plusieurs | [Rostra](examples/rostra.fr.md) ([English](examples/rostra.md)) | La discussion continue après l’arrêt d’un membre |
| appeler Legio sans JVM | [Clients HTTP](examples/http-clients.fr.md) ([English](examples/http-clients.md)) | L’exemple affiche `Legio v1 OK` |

## Qui fait quoi dans le cluster ?

```mermaid
flowchart LR
    C["Client HTTP"] --> S["Serveur Legio"]
    S --> A["Membre A · primaire de la clé"]
    J["Application Java embarquée"] --> A
    A -->|réplication| B["Membre B · copie de secours"]
    B -->|accusé| A
```

Ce schéma suit **une clé**. Pour une autre clé, B peut être primaire et A détenir la copie de secours. Un membre de données peut aussi exécuter des tâches. Un membre léger (*lite*) peut soumettre un calcul sans héberger de partitions. Un serveur est un membre de données. La console démarre aussi un membre. Le client HTTP se connecte à un serveur existant.

## Référence par sujet

Les réglages, les garanties et les limites de chaque fonction, sans parcours guidé.

| Sujet | Page |
| --- | --- |
| options des lanceurs, variables `LEGIO_*`, logs | [Configuration](reference/configuration.fr.md) |
| cohérence, expiration, persistance, requêtes, near cache | [Maps](reference/maps.fr.md) |
| files, ensembles, compteurs, topics, sessions CP et tâches, sur un membre et sur un client | [Collections et services](reference/services.fr.md) |
| plusieurs valeurs sous une clé | [MultiMap](reference/multimap.fr.md) |
| journal borné lu par séquence | [RingBuffer](reference/ring-buffer.fr.md) |
| liste ordonnée, lue et modifiée par indice | [List](reference/list.fr.md) |
| lister, mesurer et détruire les objets d’un cluster | [Objets distribués](reference/objects.fr.md) |
| formats des clés et des valeurs | [Sérialiseurs](reference/serialization.fr.md) |
| secret du cluster, TLS, jetons HTTP, chiffrement des valeurs | [Sécurité et chiffrement](reference/security.fr.md) |
| réparation, coupure réseau, états, topologie, mode CP | [Cluster](reference/cluster.fr.md) |
| ce qu’un membre expose pour être observé | [Métriques, traces et console web](reference/observability.fr.md) |
| tâches, jobs répliqués, calcul détaché | [Calcul](reference/compute.fr.md) |
| lire, transformer et écrire des données en parallèle | [Datasets](reference/datasets.fr.md) |
| fenêtres, sources, destinations, checkpoints | [Streaming](reference/streaming.fr.md) |
| fichiers répartis en blocs | [Fichiers](reference/files.fr.md) |
| à quoi sert Windows et ce qui n’y est pas garanti | [Legio sous Windows](reference/windows.fr.md) |
| services activés par membre, contrats et reprise d’un travail | [Services et capacités des membres](reference/member-capabilities.fr.md) |

La [référence du projet](REFERENCE.fr.md) garde la vue d’ensemble : fonctionnalités, modules, installation et limites connues.

## Références par composant

- **Accéder au cluster** avec la [console embarquée](../legio-console/README.fr.md), le [client en ligne de commande](../legio-cli/README.fr.md) ou le [serveur HTTP](../legio-server/README.fr.md).
- **Intégrer Legio à une application** avec le [starter Spring Boot](../legio-spring-boot-starter/README.fr.md).
- **Lire et écrire des données externes** avec [CSV](../legio-dataset-csv/README.fr.md), [Parquet](../legio-dataset-parquet/README.fr.md), [JDBC](../legio-dataset-jdbc/README.fr.md) et [Kafka](../legio-stream-kafka/README.fr.md).
- **Interroger des datasets en SQL** avec [`legio-sql`](../legio-sql/README.fr.md).
- **Exploiter** le [chart Helm](../charts/legio/README.fr.md), les [métriques](../legio-metrics/README.fr.md) et leur [envoi vers Grafana](guides/metrics-grafana.fr.md), les [traces](guides/traces-grafana.fr.md) et les [logs dans Grafana](guides/logs-grafana.fr.md).
- **Évaluer les garanties** avec les [limites connues](REFERENCE.fr.md#limites-connues) et le [banc de pannes](../legio-chaos/README.fr.md).

## Versions et évolution du projet

Les guides suivent le code de la branche consultée. Pour une version publiée, consultez
les guides du tag correspondant.

- **Suivre les changements** dans le [journal des versions](CHANGELOG.fr.md).
- **Transférer des données persistantes** avec la [sauvegarde et la restauration](guides/persistence.fr.md).
- **Comprendre les choix techniques** avec l’[architecture](ARCHITECTURE.fr.md) et les
  [mesures de performances](../scripts/performance/README.fr.md).
- **Comprendre la modularité du cœur** avec les [règles de modularité](guidelines/modularity.fr.md).
