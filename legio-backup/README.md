# legio-backup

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
[legio-persistence](../legio-persistence/README.md) pour le journal et la reprise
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
[lots durables inachevés](../legio-batch/README.md#sur-des-machines-vierges).
