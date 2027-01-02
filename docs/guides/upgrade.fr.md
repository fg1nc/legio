[Guides de Legio](../README.fr.md) / Mise à jour · [English](upgrade.md)

<!-- À garder identique à upgrade.md. -->

# Passer de la 0.10.0 à la 0.11.0

Arrêtez tous les membres, puis relancez-les tous en 0.11.0 avec les mêmes répertoires de données. Les maps persistantes
et l’état CP s’ouvrent sans conversion. Les membres ne se remplacent pas un par un : un membre 0.10.0 et un membre 0.11.0
se refusent, et n’échangent jamais de données.

Un membre est tout processus qui rejoint le cluster : un serveur, une application qui embarque Legio, une console, un membre lite.

Si vous partez de la 0.9.0, consultez d’abord [le passage à la 0.10.0](upgrade-0.10.fr.md).

## Ce que la mise à jour conserve

| Données | Après l’arrêt de tous les membres |
| --- | --- |
| Maps persistantes, y compris chiffrées et hors du tas, avec leurs expirations et leurs index | Conservées |
| Verrous, sémaphores, compteurs atomiques et maps CP, avec leurs sessions et leurs jetons | Conservés. Un verrou tenu par un membre arrêté est rendu quand sa session expire |
| Map de sortie d’un lot durable terminé, si elle est persistante | Conservée |
| Lot durable encore en cours | Refusé par la 0.11.0. Voir [avant d’arrêter](#avant-darrêter-le-cluster) |
| Autres maps, files, topics, ensembles, compteurs, maps répliquées, noms des fichiers, planifications, applications déployées | Perdus, comme à tout arrêt de tous les membres. Le contenu des fichiers reste sur les disques, mais plus rien ne le nomme |

## Vérifier les accès HTTP et JDBC

- Si un autre hôte appelle le serveur sans jeton, vérifiez [l’adresse d’écoute HTTP](#lapi-http-sans-contrôle-daccès) avant la bascule. Pensez aussi aux sondes et à Prometheus.
- Vérifiez les noms des clients HTTP et des lecteurs JDBC, y compris si vous avez essayé la RC1.
  Le journal réserve `operator`, `anonymous`, `unauthenticated` et `audit`. Renommez les comptes concernés et mettez à jour les clients.
- Pour les lecteurs JDBC embarqués, utilisez des mots de passe d’au moins 16 caractères.
  Pour JDBC sur HTTPS, vérifiez que le client accepte TLS 1.3. Consultez la [référence de sécurité](../reference/security.fr.md).

## Avant d’arrêter le cluster

1. **Laissez finir les workflows et les lots durables.** Un lot se termine avec la version qui l’a accepté. Après la mise à jour, son état
   est `FAILED` et la même demande est refusée avec la raison. Ses résultats enregistrés restent sur les disques : il
   continue si vous relancez la 0.10.0, ou vous le soumettez à la 0.11.0 sous un autre identifiant.
2. **Videz ce qui ne vit qu’en mémoire.** Consommez les files, et exportez ce que vous ne pouvez pas reconstruire. Gardez
   la liste des planifications et les JAR des applications pour les enregistrer de nouveau.
3. **Arrêtez les écritures**, puis sauvegardez les maps persistantes et copiez la sauvegarde hors des volumes des membres.

    ```bash
    legio backup before-0.11.0
    ```

La sauvegarde ne contient pas l’état CP. Pour pouvoir y revenir, copiez aussi le répertoire de données de chaque membre
une fois ce membre arrêté.

## Mettre à jour

1. Arrêtez tous les membres, consoles comprises, et vérifiez qu’il ne reste aucun processus.
2. Installez la 0.11.0. Gardez les réglages, les identités des membres et les répertoires de données. Un serveur sans
   jeton HTTP peut demander [un réglage de plus](#lapi-http-sans-contrôle-daccès).
3. Lancez tous les membres. Les maps persistantes sont servies quand ils sont tous revenus.
4. Vérifiez la version, la redondance et le nombre de membres. La redondance doit être `SAFE`.

    ```bash
    legio info
    legio doctor
    ```

5. Déployez les applications et enregistrez de nouveau les planifications, puis rouvrez les écritures.
6. Mettez à jour les clients, au rythme qui vous convient.

Sur Kubernetes, un simple `helm upgrade` remplace les pods un par un : le premier nouveau pod ne démarre pas, et les autres
restent en 0.10.0 et servent toujours. Supprimez d’abord le StatefulSet : ses pods s’arrêtent, les volumes restent, et Helm le
recrée. Les mêmes commandes sortent d’une mise à jour qui attend son premier pod.

```bash
kubectl delete statefulset <release>-legio --cascade=foreground
helm upgrade <release> charts/legio --reset-then-reuse-values --set-string image.tag=0.11.0
```

## L’API HTTP sans contrôle d’accès

En 0.10.0, l’API HTTP de `legio-server` écoutait sur toutes les interfaces, même sans jeton. En 0.11.0, un serveur sans jeton,
sans `LEGIO_HTTP_CLIENTS` et sans extension qui connecte des utilisateurs n’écoute que sur `127.0.0.1`.

| Votre serveur | Après la mise à jour |
| --- | --- |
| Avec un jeton, `LEGIO_HTTP_CLIENTS` ou une extension qui connecte des utilisateurs | Aucun changement |
| Image Docker, `docker/compose.yaml`, `docker/quickstart.yaml` ou chart Helm, sans jeton | L’API reste joignable. Un avertissement au démarrage dit qu’elle est ouverte |
| Archive, commande `legio-server`, Gradle ou votre propre image sans jeton, appelés depuis la même machine | Aucun changement par `127.0.0.1` ou `localhost`. L’adresse réseau de la machine ne répond plus |
| Les mêmes, appelés depuis une autre machine ou un conteneur (client, navigateur, Prometheus, répartiteur, sonde) | Connexion refusée tant que vous n’avez pas choisi un réglage ci-dessous |

Pour garder les appels des autres machines, réglez un jeton sur chaque serveur. Les clients l’envoient alors, et les sondes de `/health` s’en passent.

```bash
export LEGIO_HTTP_TOKEN_FILE=/etc/legio/http.token
```

Sur un réseau où chaque hôte est de confiance, vous pouvez à la place ouvrir l’API sans contrôle d’accès, comme en 0.10.0.

```bash
export LEGIO_HTTP_BIND_ADDRESS=0.0.0.0
```

La 0.10.0 ignore cette variable, mais refuse l’option `--http-bind-address`. Sans ce réglage, un membre annoncé sur
le réseau ne publie plus son adresse dans Observatory : les autres membres n’affichent pas de lien vers sa page.

## Les sondes et la NetworkPolicy du chart Helm

- Les sondes du chart utilisent leur propre port, `legio.probePort` (8081), que la 0.10.0 n’ouvre pas. Avec une image plus
  ancienne que la 0.11.0, mettez `legio.probePort: 0`.
- Une liste dans `networkPolicy.httpFrom` crée maintenant la NetworkPolicy, même avec `networkPolicy.enabled: false`. Si vous
  aviez déjà cette liste, vérifiez qu’elle nomme tous les clients de l’API, Prometheus compris, et que
  `networkPolicy.clusterFrom` nomme les applications qui rejoignent le cluster.

## Clients de l’autre version

| Client | Serveurs | Résultat |
| --- | --- | --- |
| Java ou Python 0.10.0 | 0.11.0 | Les opérations de la 0.10.0 fonctionnent |
| Java ou Python 0.11.0 | 0.10.0 | Les opérations communes fonctionnent. En Java, une soumission de tâche durable lève `UnsupportedCapabilityException` |

Le [pilote JDBC](../../legio-jdbc/README.fr.md) nécessite un service JDBC activé sur un membre 0.11.0.
Les clients HTTP Java et Python ne rejoignent pas le cluster.

## Quand les deux versions se rencontrent

| Situation | Ce qui se passe |
| --- | --- |
| Un membre 0.11.0 démarre à côté de membres 0.10.0 | Il s’arrête avec une erreur qui nomme les deux versions. Les membres 0.10.0 gardent leurs données et continuent |
| Un membre 0.10.0 démarre à côté de membres 0.11.0 | Il s’arrête. Son message identifie le protocole 4 du membre distant et renvoie à ce guide |
| Deux clusters de versions différentes se retrouvent après une coupure du réseau | Ils restent séparés, chacun avec ses données |

Le refus est journalisé en avertissement des deux côtés. L’erreur du membre qui s’arrête ressemble à ceci :

```text
Cannot join the cluster: 10.0.0.4:5701 runs Legio 0.10.0 (cluster protocol 3) and this member runs Legio 0.11.0 (cluster protocol 4): they cannot share a cluster.
```

Le [redémarrage un par un](rolling-restart.fr.md) de la console s’adresse à des serveurs qui gardent leur version.

## Revenir à la 0.10.0

Arrêtez les écritures et tous les membres. Avant de créer des objets propres à la 0.11.0,
le retour sur les mêmes disques a conservé les maps persistantes et l’état CP dans
[les essais de mise à jour](../../scripts/qualification/upgrade/README.fr.md). Un lot commencé en 0.10.0
a pu y reprendre son travail.

Après des écritures propres à la nouvelle version, restaurez ensemble les copies des répertoires
prises avant la mise à jour et relancez tous les membres en 0.10.0. Les écritures postérieures à ces
copies seront perdues. Prévoyez leur export ou leur rejeu avant le retour arrière.
La 0.10.0 ne fournit ni le catalogue JDBC ni les abonnements CDC de la 0.11.0.
