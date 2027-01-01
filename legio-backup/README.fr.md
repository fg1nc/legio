<!-- À garder synchronisé avec README.md. -->

# legio-backup

[English](README.md)

Ajoutez ce module au membre embarqué qui lance une sauvegarde ou une restauration.
Le serveur et la console l’incluent déjà.

```kotlin
dependencies {
    implementation("io.fginc.legio:legio:$legioVersion")
    runtimeOnly("io.fginc.legio:legio-persistence:$legioVersion")
    runtimeOnly("io.fginc.legio:legio-backup:$legioVersion")
}
```

Le membre découvre le fournisseur de `MapArchive` via `ServiceLoader`, sur le classpath
comme sur le module path. Les autres membres de données utilisent
[legio-persistence](../legio-persistence/README.fr.md) pour le journal et la reprise
locale des maps persistantes. Seul le membre qui lance la sauvegarde ou la
restauration doit disposer de `legio-backup`.

## Sauvegarder et restaurer

1. Configurez les [maps persistantes](../docs/reference/maps.fr.md#maps-persistantes) puis appelez
   `node.backupMaps(dir)` avec un répertoire neuf ou vide. Le cluster suspend les
   écritures pendant la copie. Le module synchronise les fichiers des partitions,
   vérifie que le cluster est toujours passif puis publie le manifeste en dernier.
2. Conservez le répertoire entier et gardez-le intact pendant la restauration.
   Sur le membre cible, appelez `node.restoreMaps(dir)`. Le nombre de partitions
   doit correspondre. Par défaut, la cible doit rendre persistantes toutes les maps
   de l’archive. `RestoreMode.ALLOW_VOLATILE_MAPS` autorise un import en mémoire.
3. Avant de modifier la première partition, le module vérifie le manifeste, les
   en-têtes, les sommes de contrôle, les compteurs et la taille totale. Il relit
   ensuite les partitions par lots et attend les confirmations des répliques.
   Si le réseau tombe pendant cette seconde passe, certaines écritures peuvent
   déjà être visibles. L’erreur indique les partitions confirmées et incertaines.
   La fusion conserve la version la plus récente et peut être relancée.

Les archives conservent les partitions `LGBK` version 1 et les manifestes de
versions 1 et 2. Elles excluent les files d’écriture différée et les arbres Files.
Pour une copie exacte, restaurez dans un cluster vide.
Après la restauration, un appel de plus relance les
[lots durables inachevés](../legio-batch/README.fr.md#sur-des-machines-vierges).

## Catalogue SQL

Pour sauvegarder une table gérée et ses lignes ensemble, activez les deux options
`--jdbc-persistent-catalog --persistent-maps=customers` sur tous les membres de stockage
des deux clusters. Pour un membre embarqué, configurez
`LegioConfig.builder().persistentMaps(SqlMaps.DECLARED, "customers")` et ajoutez
`legio-sql` aux membres qui lancent les opérations. Utilisez ensuite les mêmes appels
`node.backupMaps(dir)` et `node.restoreMaps(dir)` que pour les autres maps.

La configuration explicite du catalogue est indépendante de l’ouverture du port JDBC.
Le motif `*` ne sélectionne aucune map interne. La copie du catalogue comprend les
déclarations Java et les définitions gérées avec leur identité, leurs types, leur clé
et leurs contraintes. Les règles d’accès et les mots de passe JDBC restent dans
la configuration de la cible. Une déclaration Java seule ne rend pas sa map persistante.

Le fournisseur SQL vérifie que chaque table gérée repose sur une map persistante,
même vide. Dans le cas contraire, la sauvegarde échoue avant la publication du manifeste.
Les propriétés facultatives `catalog.N` des manifestes v1 et v2 identifient les catalogues
ainsi vérifiés. Les sauvegardes antérieures restent lisibles. Si une ancienne définition
gérée n’a aucune entrée de données dans l’archive, on ne peut pas distinguer une table vide
d’une map volatile omise. La restauration refuse alors l’archive avant la première écriture.

Restaurez une archive de confiance dans un cluster vide. Le membre cible vérifie les
définitions avant de modifier les partitions. Il publie le catalogue après confirmation
des données par toutes les répliques. Une panne réseau peut laisser une partie des
lignes, ou une partie des définitions si toutes les lignes ont déjà été confirmées.
Relancez la restauration avec la même archive avant de rouvrir l’accès JDBC.
La fusion garde les versions les plus récentes, sans transaction globale.
`RestoreMode.ALLOW_VOLATILE_MAPS` permet un import en mémoire mais ne permet pas
de rendre le catalogue durable si les lignes d’une table gérée restent volatiles.
