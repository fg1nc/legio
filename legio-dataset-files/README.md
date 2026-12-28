# legio-dataset-files

Ce que partagent les connecteurs de fichiers des datasets, [CSV](../legio-dataset-csv/README.md) et
[Parquet](../legio-dataset-parquet/README.md) : trouver les fichiers d’un emplacement, et écrire un fichier par
partition, une seule fois (`PartFiles`). Le module n’a aucune dépendance et ne connaît aucun format.

Il arrive avec ces connecteurs. Ce n’est pas une API pour les applications : le module JPMS `io.fginc.legio.dataset.files`
n’exporte son paquet que vers eux.
