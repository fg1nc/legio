[Guide de Legio](../README.fr.md) / Persistance · [English](persistence.md)

<!-- À garder synchronisé avec persistence.md. -->

# Vérifier un redémarrage et une restauration

La réplication conserve une autre copie pendant la vie du cluster. Pour relire une map après l’arrêt de **tous** ses membres, configurez sa persistance sur chaque membre de données. Une sauvegarde séparée permet de reconstruire les maps persistantes dans un autre cluster.

## 1. Créer une commande et la sauvegarder

Ouvrez un terminal à la racine du dépôt, sans réglages Legio préexistants. Cet exercice utilise des répertoires temporaires neufs. Gardez le même terminal pour les trois étapes.

```bash
./gradlew :legio-console:installDist
console="$PWD/legio-console/build/install/legio-console/bin/legio-console"
atelier="$(mktemp -d)"
export LEGIO_CLUSTER_NAME=atelier-persistant LEGIO_MULTICAST=false
export LEGIO_BIND_ADDRESS=127.0.0.1 LEGIO_DATA_DIR="$atelier/membre"
export LEGIO_PERSISTENT_MAPS=commandes LEGIO_PERSISTENCE_SYNC=always
export LEGIO_BACKUP_DIR="$atelier/sauvegardes"
"$console" --data
```

```text
use commandes
put A Paris
get A
persistence
backup essai
quit
```

Vérifiez `Paris`, l’état `SERVING` et une sauvegarde `essai` avec une entrée. Le dossier de sauvegarde doit être neuf ou vide. Pendant la copie, le cluster passe temporairement en `PASSIVE` et refuse les écritures. En exploitation, planifiez cette interruption et conservez une copie de la sauvegarde en dehors du volume du membre.

## 2. Redémarrer avec le même dossier

Relancez `"$console" --data` dans le shell, sans modifier les variables. Dans la console, exécutez les trois commandes suivantes.

```text
persistence
get commandes A
quit
```

La ligne de récupération doit indiquer une entrée relue et la requête répondre `Paris`. Cette étape utilise le journal du membre. Elle n’a pas besoin de la sauvegarde `essai`.

## 3. Restaurer sur une cible vide

Le processus suivant utilise une nouvelle identité et un répertoire vide. Il conserve le même nombre de partitions, la même déclaration de maps persistantes et l’accès à la sauvegarde.

```bash
LEGIO_CLUSTER_NAME=verification LEGIO_DATA_DIR="$atelier/cible" "$console" --data
```

```text
restore essai
get commandes A
quit
```

Vérifiez une entrée restaurée et `Paris`. Pour valider une sauvegarde réelle, comparez aussi les nombres d’entrées et des valeurs métier de référence. Sur une cible non vide, la restauration **fusionne** les versions. Des valeurs récentes peuvent donc rester et des suppressions anciennes dont les marqueurs ont expiré peuvent être annulées.

## Récupérer des copies mises de côté

Un membre qui revient après que les autres ont tourné sans lui peut [mettre ses copies de côté](../reference/maps.fr.md#copies-mises-de-côté). Son message `ERROR` donne le répertoire. Ces copies peuvent contenir des écritures confirmées qu’aucun autre membre ne détient. Elles peuvent aussi contenir des entrées supprimées depuis.

Travaillez sur une copie du répertoire. Démarrez dessus un membre seul, avec un nom de cluster à lui. Donnez-lui les mêmes maps persistantes et le même nombre de partitions que le cluster, et aucun `MapStore`.

```bash
cp -a "<data dir>/maps/set-aside/<heure UTC>" "$atelier/relecture"
LEGIO_CLUSTER_NAME=relecture LEGIO_DATA_DIR="$atelier/lecteur" \
  LEGIO_PERSISTENCE_DIR="$atelier/relecture" "$console" --data
```

```text
get commandes A
backup mises-de-cote
quit
```

Comparez les valeurs avec celles du cluster. Copiez la sauvegarde dans le dossier de sauvegarde d’un membre, puis lancez-y `restore mises-de-cote`. La version la plus récente de chaque entrée gagne. Une entrée supprimée depuis plus de `tombstoneTtl` revient : supprimez-la de nouveau. Si plusieurs membres ont mis des copies de côté, recommencez pour chacun.

## Choisir ce qui doit survivre

- `always` attend la synchronisation disque. `interval`, par défaut, synchronise périodiquement avec un intervalle de 100 ms. Une coupure peut alors faire perdre des écritures récentes. `none` laisse le système décider de la synchronisation.
- Conservez le dossier de données et son identité sur un volume durable propre à chaque membre. Le dossier temporaire de l’exercice convient uniquement à un essai.
- `LEGIO_FILES_STORE=disk` stocke les blocs de fichiers. Après un arrêt complet, les blocs seuls ne permettent pas de retrouver les noms et l’arborescence. La sauvegarde des maps persistantes ne constitue pas une sauvegarde des fichiers.

[Référence de reprise](../reference/maps.fr.md#maps-persistantes) · [Fichiers](../reference/files.fr.md#fichiers) · [Suite — exploitation](operations.fr.md)
