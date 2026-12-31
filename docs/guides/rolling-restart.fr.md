[Guide de Legio](../README.fr.md) / [Maintenance](maintenance.fr.md) · [English](rolling-restart.md)

<!-- À garder synchronisé avec rolling-restart.md. -->

# Redémarrer les serveurs un par un

La console lite permet de renouveler les JVM d’un cluster sans lancer chaque
commande à la main. Elle attend que chaque serveur ait repris sa place et que
les données aient retrouvé toutes leurs copies avant de passer au suivant.
La procédure réutilise le binaire installé. Elle n’installe aucune nouvelle version : pour en changer, [arrêtez d’abord tous les membres](upgrade.fr.md).

## Préparer le cluster

- Utilisez des serveurs de même version lancés avec `--supervise`, un répertoire
  d’identité persistant par membre et des adresses stables. Configurez plusieurs
  pairs dans `--seeds` pour permettre au premier serveur de rejoindre le cluster.
- Suivez les [prérequis du drain](maintenance.fr.md#préparer-le-serveur).
  Le cluster doit être actif, avec des copies complètes et suffisamment de membres
  pour un retrait. Avec une copie de secours, prévoyez au moins trois serveurs.
- La séquence couvre **tous les membres de données** dans l’ordre affiché. Une
  console lite ne fait jamais partie des cibles. Un serveur sans superviseur,
  un membre de données embarqué ou la présence de votants Raft empêchent
  l’opération. Utilisez la maintenance individuelle pour les serveurs éligibles
  si le reste du cluster ne peut pas être redémarré ainsi.
- La console utilise le même [accès de maintenance](maintenance.fr.md#préparer-le-serveur)
  pour chaque étape, y compris après un changement de génération. En local sous
  le même compte, lancez simplement `legio-console --ui`. Sur un cluster géré,
  utilisez le profil autorisé par `LEGIO_MAINTENANCE_ADMIN`.
  L’exemple suivant concerne uniquement quatre serveurs avec jeton explicite.

```bash
export LEGIO_TOKEN_FILE="$HOME/.legio/operateur"
export LEGIO_MAINTENANCE_SERVERS=http://127.0.0.1:8080,http://127.0.0.1:8081,http://127.0.0.1:8082,http://127.0.0.1:8083
legio-console --ui --seeds=127.0.0.1:5701,127.0.0.1:5702
```

## Piloter depuis le navigateur

1. Ouvrez **Membres → Redémarrage** dans la console. L’interface
   servie par chaque serveur reste en lecture seule.
2. Cliquez sur **Préparer le plan**. Ce contrôle lit chaque état opérateur sans
   changer le placement. Vérifiez les adresses, les identités et les générations.
   Le plan reste valable une minute.
3. Cliquez sur **Redémarrer progressivement**, relisez la liste et confirmez.
   Gardez cet onglet ouvert au premier plan. La progression indique le nombre
   de serveurs réintégrés et l’étape en cours.
4. Attendez la confirmation de la dernière réintégration. Vérifiez la redondance
   et les transferts dans **Accueil**.

Pour chaque serveur, la console demande le drain, attend un état `READY`
récent et confirme cet état directement auprès de la cible. Le serveur
revérifie les conditions au moment du redémarrage. La console attend le retour
de la même identité à la même adresse avec une génération supérieure et le
marqueur de maintenance. Elle demande alors la réintégration. Elle vérifie les
copies actives, les quorums, les transferts et la redondance `SAFE` sur des
relevés espacés d’au moins deux secondes. Un relevé incomplet ne suffit jamais.

## Suspendre et reprendre la main

**Suspendre après la commande en cours** empêche les commandes suivantes.
Une commande déjà envoyée peut finir. Par exemple, un drain peut continuer
jusqu’à `READY` sans que le serveur se coupe.

Une réponse incertaine, une perte de pair, une génération imprévue ou cinq
minutes sur une étape interrompent la séquence. La fermeture ou le rechargement
de l’onglet pilote arrête l’envoi des commandes. Après quinze secondes sans
progression de la page, le plan est considéré comme suspendu. Une page rouverte
affiche le suivi sans reprendre les opérations. Le plan est en mémoire dans la
console et disparaît si son processus quitte. Une seule séquence est possible par
console. N’utilisez pas plusieurs consoles pour piloter simultanément le cluster.

Avant toute nouvelle tentative, contrôlez la cible et sa génération dans
**Membres**. Si elle reste en maintenance, [terminez ou annulez
l’intervention](maintenance.fr.md#arrêter-redémarrer-ou-annuler). En cas de doute
sur une commande, contrôlez directement le serveur avant de la répéter.
Un nouveau plan repart du premier serveur, y compris si certaines JVM
ont déjà redémarré. Pour ne traiter que les membres restants, utilisez les
commandes individuelles.
