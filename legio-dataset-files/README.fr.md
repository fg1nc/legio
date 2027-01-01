<!-- À garder synchronisé avec README.md. -->

# legio-dataset-files

[English](README.md)

Ce que partagent les connecteurs de fichiers des datasets, [CSV](../legio-dataset-csv/README.fr.md) et
[Parquet](../legio-dataset-parquet/README.fr.md) : trouver les fichiers d’un emplacement, et écrire un fichier par
partition, une seule fois, même si toute l’écriture est relancée (`PartFiles`). Le module n’a aucune dépendance et ne connaît aucun format.

Pendant une écriture, le répertoire contient des fichiers cachés, supprimés à la fin :

| Fichier | Rôle |
|---|---|
| `.write.<id><extension>.<partitions>` | L’écriture `<id>` est annoncée ici. Une relance avec un autre nombre de partitions est refusée. |
| `.part-0000N<extension>.<id>` | La partition est écrite, pas encore visible. Avec `.<uuid>.tmp` en plus, une tentative est en cours. |
| `.committing.<id>.<uuid>` | Une exécution veut le répertoire et vérifie qu’elle y est seule. Elle retire ce fichier si une autre écriture est là. |
| `.commit.<id>` | L’écriture a pris le répertoire et montre ses fichiers. Une relance continue les renommages. |
| `.overwrites.<id>.<uuid>` | Les noms des fichiers et marques que l’écriture pourra remplacer, un par ligne : ceux vus à son annonce. |
| `.earlier.<uuid>` | Le `_SUCCESS` d’une écriture en cours de remplacement. |
| `.gone.<uuid>` | Un fichier de l’écriture remplacée, sur le point d’être supprimé. |

Avec remplacement, les fichiers de l’écriture précédente restent visibles jusqu’à ce que toutes les partitions soient
écrites. La validation met alors `_SUCCESS` de côté, supprime ces fichiers, puis montre les nouveaux. Entre-temps, le
répertoire montre une partie d’une seule écriture, sans `_SUCCESS`.

`_SUCCESS` termine l’écriture. Chaque ligne nomme une écriture, la plus récente d’abord : `<id> <partitions> <extension>
written`, ou `replaced` si une autre s’est terminée avant elle dans ce répertoire.

Il arrive avec ces connecteurs. Ce n’est pas une API pour les applications : le module JPMS `io.fginc.legio.dataset.files`
n’exporte son paquet que vers eux.
