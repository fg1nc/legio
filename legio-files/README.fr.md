<!-- À garder synchronisé avec README.md. -->

# Fichiers partagés

[English](README.md)

Importez `io.fginc.legio.files.api.*` pour utiliser la façade locale. Voir les [dépendances par rôle](../docs/reference/member-capabilities.fr.md#façades-et-contrats).

Ajouter `legio-files` à l’exécution sur les membres qui ouvrent des fichiers. Ils peuvent être légers et ne détenir aucune partition. Sélectionner le service avant de démarrer le membre.

```java
var config = LegioConfig.builder()
        .service(LegioFiles.SERVICE)
        .build();
try (var node = LegioNode.start(config)) {
    var report = LegioFiles.on(node, "docs").path("report.txt");
    Files.writeString(report, "Rapport du jour");
    System.out.println(Files.readString(LegioFiles.fileSystem(node).getPath("/docs/report.txt")));
}
```

Le module fournit le schéma NIO `legio:` sur le classpath et le module path. Seuls les membres qui sélectionnent le service y attachent leur système de fichiers. `Path.of(URI.create("legio:/docs/report.txt"))` convient quand un seul cluster est attaché. Sinon indiquer le cluster, par exemple `legio://production/docs/report.txt`. L’arrêt du membre détache son système de fichiers.

Les membres de stockage ont seulement besoin de `legio-core` et `legio-api`. Le module écrit des blocs immuables de 4 Mio au maximum dans les maps réservées `__legio.binary:files/<arbre>/@blocks`. Le catalogue reste à la racine `__legio.binary:files`. Le marqueur `@blocks` indique le stockage à utiliser, même quand aucun moteur Files ne tourne. Les écritures confirment les copies disponibles avant de publier le fichier. Les transferts de partitions transportent les entrées, y compris les blocs, sans exécuter le moteur de fichiers.

Chaque lecture de bloc vérifie la longueur et le SHA-256 enregistré dans le manifeste. Si la copie primaire est absente ou illisible, la lecture interroge les autres copies. Si aucune copie valide ne répond, la lecture échoue avec une `IOException`. Les lecteurs maintiennent un bail sur la version ouverte. `LegioFiles.on(node, "docs").sweep()` récupère les restes d’écritures interrompues et libère les versions devenues inutiles.

`:legio-files:test` vérifie l’activation et le détachement NIO. `:legio-core:simTest --tests '*SimulatedFilesRolesTest'` remplace les deux membres de stockage après la perte du seul client, relit les octets depuis un autre membre léger et simule un bloc altéré puis manquant.
