[Guide de Legio](../README.fr.md) / Exploitation · [English](operations.md)

<!-- À garder synchronisé avec operations.md. -->

# Diagnostiquer un cluster

Pour observer un cluster existant sans modifier le placement des partitions, utilisez le [client HTTP `legio`](../../legio-cli/README.fr.md) si un [serveur](../../legio-server/README.fr.md) est déjà disponible. La console embarquée rejoint le cluster en lite par défaut. Utilisez `--data` pour héberger des partitions. Sur une console déjà ouverte, commencez par ces commandes en lecture seule.

```text
members
info
persistence
```

Conservez l’heure, la version, les membres et leurs rôles, la redondance et le nombre de partitions touchées. Dans les journaux partagés, retirez les secrets et les valeurs métier.

| Symptôme | Premier contrôle | Action |
| --- | --- | --- |
| Deux processus restent seuls | Nom du cluster, port effectivement choisi et adresse annoncée | Vérifier que les deux processus atteignent le même point de contact et utilisent des dossiers distincts. Un port occupé peut conduire au port suivant. |
| `AT_RISK` | Nombre de membres de données `ALIVE` | Prévoir au moins `1 + LEGIO_BACKUP_COUNT` membres de données. Un membre léger n’héberge aucune copie. |
| Une copie reste en `SYNCING` | Arrivées et départs, espace disque, erreurs réseau | Stabiliser les membres et suivre le rattrapage avant de retirer une autre copie. |
| `WAITING` après un arrêt complet | Liste des membres attendus et échéance de reprise | Redémarrer les membres manquants avec leurs volumes d’origine. Conserver les volumes absents pour la récupération. |
| Partition signalée perdue | Quelles copies sont absentes ? | Chercher les volumes ou valider une sauvegarde sur une cible isolée. Accepter une perte réinitialise les partitions concernées à vide. |
| Écriture refusée | État `PASSIVE`, seuil de cohérence, capacité, erreurs de synchronisation disque | Identifier la cause avant de réessayer. Après une erreur de synchronisation, vérifier le disque avant de redémarrer le membre. |
| Résultat inconnu | Identifiant métier et résultat déjà observé | [Réconcilier l’opération](data.fr.md) avant toute nouvelle tentative. |

Avant un arrêt planifié, suivez le [guide de maintenance](maintenance.fr.md) pour évacuer les copies et contrôler leur disponibilité sur les autres serveurs.

## Interpréter une époque de partition après reprise

Dans `legio.clusterInfo().partitions()`, `PartitionInfo.epoch()` donne la plus haute époque
signalée pour la partition. Elle permet à une copie de refuser les écritures d’un ancien
primaire. Une valeur élevée ne suffit donc pas à conclure à une panne. Vérifiez le retour
des copies à `ACTIVE`, la redondance et le résultat des opérations.

Une époque reste en mémoire sans délai d’expiration fixe. Si la seule copie qui la connaît
redémarre avant de la transmettre, cette époque peut disparaître. Si une copie la communique
au membre qui revient, elle peut au contraire survivre au redémarrage successif de tous les
membres. Après un arrêt complet, sans ancien échange en transit, les membres reconstruisent
les époques. Le journal des maps persistantes restitue les versions des entrées. Une époque
plus faible après cette reprise ne signale donc pas à elle seule une perte de données.
Les groupes CP conservent séparément leurs termes Raft.

## Diagnostic HTTP

Utilisez la même version du client et du serveur (0.11.0 pour cette version).
Pendant une mise à jour, voyez [quels clients fonctionnent avec quels serveurs](upgrade.fr.md#clients-de-lautre-version).
Lancez le diagnostic depuis un terminal. Si le serveur
exige une authentification, indiquez le fichier du jeton opérateur dans `LEGIO_TOKEN_FILE`.

```bash
legio --server https://noeud.example.org doctor --json
```

Un code de sortie `5` signale une anomalie détectée. Un rapport `INCOMPLETE` indique que certains
contrôles sont indisponibles. Lisez tout de même `checks.copies.status` et les autres
[contrôles disponibles](../../legio-cli/README.fr.md#diagnostic-avec-doctor).
Pour reproduire le passage d’un état dégradé à un état sain sans serveur existant, lancez
`./gradlew demo -Pdemo=doctor` à la racine du dépôt.

Si les réponses ralentissent, comparez les [métriques TCP](../../legio-metrics/README.fr.md)
sur le même intervalle. Le rapport entre les accroissements de `legio_tcp_request_seconds_total`
et de `legio_tcp_responses_total` donne le temps moyen des requêtes ayant reçu une réponse,
file d’attente et traitement distant compris. Sans réponse, cette moyenne est indéfinie.

## Passer du poste local à plusieurs machines

1. Relever les [paramètres](../reference/configuration.fr.md#configuration) qui doivent concorder, dont nom du cluster, partitions, réplication, maps persistantes et classes applicatives.
2. Réserver le réseau des membres aux machines de confiance. Les membres peuvent exécuter des tâches chez leurs pairs. Configurer l’authentification du cluster et le chiffrement TLS selon le [guide de sécurité](../reference/security.fr.md#sécurité).
3. Vérifier séparément l’adresse d’écoute et les droits de l’API HTTP. Ne déduire aucune protection du serveur HTTP à partir de la seule configuration du transport entre membres.
4. Avant la première mise en service, observer une perte de membre sur une plateforme d’essai, vérifier le retour à `SAFE` et [restaurer une sauvegarde](persistence.fr.md) sur une cible vierge.

[Indicateurs JMX et Prometheus](../../legio-metrics/README.fr.md) · [Déploiement Kubernetes](../../charts/legio/README.fr.md) · [Retour au guide](../README.fr.md)
