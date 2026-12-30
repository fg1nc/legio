[Guide de Legio](../README.fr.md) / [Maintenance](maintenance.fr.md) · [English](maintenance-simulation.md)

<!-- À garder synchronisé avec maintenance-simulation.md. -->

# Simuler le retrait d’un serveur

Avant de retirer un serveur, vérifiez quels membres reprendront ses primaires et
sur lesquels le cluster devra créer des copies. La simulation laisse les écritures
ouvertes. Elle ne modifie ni le placement ni le marqueur de maintenance.

## Depuis la console web

Ouvrez la [console de maintenance](maintenance.fr.md#préparer-le-serveur) en local, avec Trusted Nodes ou avec un jeton explicite.
Dans **Membres**, sélectionnez un serveur actif, ouvrez l’onglet **Maintenance** de son volet
et cliquez sur **Simuler le retrait**. Le volet donne l’heure de la simulation, le premier
motif de refus éventuel et, si le placement a pu être calculé, les destinations.
La page servie par `legio-server` reste en lecture seule.

Pour agir après la simulation, utilisez séparément **Mettre en maintenance**.
Une simulation réussie ne donne jamais le droit d’arrêter le serveur.

## Depuis le client

Ciblez le serveur à évacuer. Relevez son UUID et sa génération avec la première
commande et remplacez les deux paramètres ci-dessous.

```bash
export LEGIO_SERVER=http://127.0.0.1:8081
export LEGIO_TOKEN_FILE="$HOME/.legio/operateur"
legio maintenance status
id='<UUID du serveur>'
generation='<génération affichée>'
legio maintenance preview "$id" "$generation"
legio maintenance preview "$id" "$generation" --json
```

Le shell de la console accepte aussi `maintenance preview <uuid> <génération>`.
L’API Java propose `LegioNode.previewMaintenance(uuid, generation)`. En HTTP, envoyez
une requête GET authentifiée à `/cluster/maintenance?key=<uuid>%40<génération>&value=preview`.

## Lire le résultat

Une simulation exécutée retourne un rapport même en cas de refus. Pour automatiser
le contrôle, vérifiez le champ JSON `feasible` et consultez `reason` si sa valeur
est fausse. Un UUID ou une génération périmés provoquent une erreur HTTP 409.
Une destination pleine peut être affichée avec son estimation et un refus.
Un échec de contrôle local peut laisser la liste vide.

| Champ par destination | Signification |
| --- | --- |
| `copies` | Nombre de nouvelles copies physiques, primaires ou de secours |
| `primaries` | Nombre de rôles primaires repris, y compris les promotions de copies déjà présentes |
| `liveBytes` | Octets des entrées vivantes des nouvelles copies, clés et blocs compris |
| `blockBytes` | Estimation pour les blocs de fichiers |
| `nativeBytes` | Estimation pour la mémoire hors tas |

Ces volumes se recouvrent. Ne les additionnez pas. Une promotion peut ne nécessiter
aucune nouvelle copie. Le trafic réel dépend aussi de la synchronisation, des
métadonnées et des écritures en cours.

La simulation utilise le placement et les contrôles du drain réel, dont les
quorums, la topologie, l’état des copies et les budgets des destinations. Elle
ne réserve aucune capacité et ne prédit pas la mémoire disponible dans le tas
Java. Si l’état du cluster change, relancez-la. La commande `start` ferme
l’admission locale puis refait les vérifications avant de publier le retrait.
