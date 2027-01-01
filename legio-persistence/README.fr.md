<!-- À garder synchronisé avec README.md. -->

# legio-persistence

[English](README.md)

Ajoutez ce module aux membres de données qui conservent des [maps persistantes](../docs/reference/maps.fr.md#maps-persistantes)
ou des [blocs de fichiers sur disque](../docs/reference/files.fr.md#blocs-sur-disque). Le serveur, la console et les exemples
l’incluent déjà. Pour un membre embarqué, utilisez la même version que le cœur.

```kotlin
dependencies {
    implementation("io.fginc.legio:legio:$version")
    runtimeOnly("io.fginc.legio:legio-persistence:$version")
}
```

Pour un premier essai, donnez à chaque membre son propre répertoire de données.
Gardez ce répertoire et le nom du cluster au redémarrage.

```sh
export LEGIO_DATA_DIR="$PWD/membre-a"
export LEGIO_PERSISTENT_MAPS=commandes
export LEGIO_PERSISTENCE_SYNC=always
```

Pour stocker aussi les blocs sur disque, définissez `LEGIO_FILES_STORE=disk`.
Le fournisseur sélectionné par `PersistenceProvider` doit être unique. Si le membre
demande la persistance et que le module manque, le démarrage échoue. Le stockage
en mémoire et la conservation de l’identité du membre restent autonomes.

Le module verrouille les répertoires, journalise chaque mutation avant de l’appliquer
et relit les instantanés et les journaux au démarrage. Il contrôle les sommes de
vérification et tente de déplacer les fichiers endommagés dans `corrupt/`.
Si le déplacement échoue, il tente de supprimer le fichier. Ses avertissements
précisent le résultat pour chaque fichier. Le membre signale les partitions
touchées, ordonne les mutations, réplique les entrées et décide quand les servir
à nouveau.
Le format des fichiers est inchangé.

Quand un membre revient trop tard pour servir ses copies, le module les garde dans `set-aside/`
si elles peuvent contenir des écritures que les autres n’ont pas.
Voir [Copies mises de côté](../docs/reference/maps.fr.md#copies-mises-de-côté).

Pour une copie indépendante du disque du membre, ajoutez [legio-backup](../legio-backup/README.fr.md)
sur le membre qui lance la sauvegarde. Le [guide de reprise](../docs/guides/persistence.fr.md)
montre comment tester un redémarrage et une restauration.

```sh
./gradlew :legio-persistence:test :legio-core:test --tests '*DurablePartitionStore*Test' --tests '*RestartTest' :legio-core:simTest --tests '*PersistenceSimulationTest'
```
