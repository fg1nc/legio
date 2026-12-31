[Guides de Legio](../README.fr.md) / Mise à jour · [English](upgrade.md)

<!-- À garder identique à upgrade.md. -->

# Passer de la 0.9.0 à la 0.10.0

Arrêtez tous les membres, puis relancez-les tous en 0.10.0 avec les mêmes répertoires de données. Les maps persistantes
et l’état CP s’ouvrent sans conversion. Ne remplacez pas les membres un par un : un membre 0.9.0 et un membre 0.10.0
s’acceptent dans le même cluster, mais des écritures entre eux échouent ou se perdent.

Un membre est tout processus qui rejoint le cluster : un serveur, une application qui embarque Legio, une console, un membre lite.

## Ce que la mise à jour conserve

| Données | Après l’arrêt de tous les membres |
| --- | --- |
| Maps persistantes, y compris chiffrées et hors du tas, avec leurs expirations et leurs index | Conservées |
| Verrous, sémaphores, compteurs atomiques et maps CP, avec leurs sessions et leurs jetons | Conservés. Un verrou tenu par un membre arrêté est rendu quand sa session expire |
| Map de sortie d’un lot durable terminé, si elle est persistante | Conservée |
| Lot durable encore en cours | Refusé par la 0.10.0. Voir [avant d’arrêter](#avant-darrêter-le-cluster) |
| Autres maps, files, topics, ensembles, compteurs, maps répliquées, noms des fichiers, planifications, applications déployées | Perdus, comme à tout arrêt de tous les membres. Le contenu des fichiers reste sur les disques, mais plus rien ne le nomme |

## Avant d’arrêter le cluster

1. **Laissez finir les lots durables.** Un lot se termine avec la version qui l’a accepté. Après la mise à jour, son état
   est `FAILED` et la même demande est refusée avec la raison. Ses résultats enregistrés restent sur les disques : il
   continue si vous relancez la 0.9.0, ou vous le soumettez à la 0.10.0 sous un autre identifiant.
2. **Videz ce qui ne vit qu’en mémoire.** Consommez les files, et exportez ce que vous ne pouvez pas reconstruire. Gardez
   la liste des planifications et les JAR des applications pour les enregistrer de nouveau.
3. **Arrêtez les écritures**, puis sauvegardez les maps persistantes et copiez la sauvegarde hors des volumes des membres.

    ```bash
    legio backup before-0.10.0
    ```

La sauvegarde ne contient pas l’état CP. Pour pouvoir y revenir, copiez aussi le répertoire de données de chaque membre
une fois ce membre arrêté.

## Mettre à jour

1. Arrêtez tous les membres, consoles comprises, et vérifiez qu’il ne reste aucun processus.
2. Installez la 0.10.0. Gardez les réglages, les identités des membres et les répertoires de données.
3. Lancez tous les membres. Les maps persistantes sont servies quand ils sont tous revenus.
4. Vérifiez la version, la redondance et le nombre de membres. La redondance doit être `SAFE`.

    ```bash
    legio info
    legio doctor
    ```

5. Déployez les applications et enregistrez de nouveau les planifications, puis rouvrez les écritures.
6. Mettez à jour les clients, au rythme qui vous convient.

Sur Kubernetes, un simple `helm upgrade` remplace les pods un par un. Supprimez d’abord le StatefulSet : ses pods
s’arrêtent, les volumes restent, et Helm le recrée.

```bash
kubectl delete statefulset <release>-legio --cascade=foreground
helm upgrade <release> charts/legio --reset-then-reuse-values --set-string image.tag=0.10.0
```

## Clients de l’autre version

| Client | Serveurs | Résultat |
| --- | --- | --- |
| Java ou Python 0.9.0 | 0.10.0 | Les opérations de la 0.9.0 fonctionnent |
| Java ou Python 0.10.0 | 0.9.0 | Les opérations de la 0.9.0 fonctionnent. Une nouvelle lève `UnsupportedCapabilityException` (`UnsupportedCapability` en Python) et ne change rien |

Utilisez les nouvelles opérations quand **tous** les membres sont en 0.10.0. [Les capacités d’un serveur](../reference/maps.fr.md#capacités-dun-serveur)
disent ce qu’il offre, pas ce qu’offrent les autres membres.

## Pourquoi pas un membre à la fois

Avec les deux versions dans un même cluster :

- `putAll` depuis un membre 0.9.0 peut revenir sans erreur alors que **des entrées manquent**.
- `put`, `set`, `putIfAbsent`, et `putAll` depuis un membre 0.10.0, échouent avec `UnknownOutcomeException` quand une clé
  appartient à un membre de l’autre version. Les jobs, les planifications et les fichiers, qui s’en servent, aussi.
- Les ensembles, les compteurs et les maps répliquées ne sont pas copiés vers le membre qui arrive. Il répond 0 ou vide,
  sans erreur.
- Un membre CP en 0.9.0 saute les nouvelles commandes des sémaphores et des références atomiques. Il a alors une autre
  valeur que les autres membres CP, et répond avec elle s’il devient leader.

Le [redémarrage un par un](rolling-restart.fr.md) de la console s’adresse à des serveurs qui gardent leur version.

## Revenir à la 0.9.0

Arrêtez tous les membres, puis relancez-les tous en 0.9.0 avec les mêmes répertoires de données.

| Écrit avec la 0.10.0 | Résultat en 0.9.0 |
| --- | --- |
| Seulement ce que sait faire la 0.9.0 | Les maps persistantes et l’état CP sont relus. Un lot durable commencé en 0.9.0 continue après ses résultats enregistrés |
| Des entrées avec une inactivité maximale ou une durée de vie changée | Relues |
| Des permis de sémaphore changés | Les changements encore dans le journal CP sont ignorés, avec un avertissement. Le nombre de permis peut être faux |
| Une référence atomique | Ignorée, avec un avertissement. Dès qu’un instantané CP la contient, les membres ne démarrent pas : `Unknown CP snapshot version 2` |

Après la première référence atomique ou le premier changement de permis, revenez avec les répertoires copiés avant la mise à jour.
Une sauvegarde des maps faite en 0.10.0 se restaure en 0.9.0.
