<!-- À garder synchronisé avec README.md. -->

# legio-reports

[English](README.md)

Pour un membre embarqué, ajoutez `runtimeOnly("io.fginc.legio:legio-reports:$legioVersion")`.
Le module fournit la bannière, le tableau aligné de `ClusterInfo.toString()` et les descriptions
du sérialiseur par défaut. Sans lui, un membre peut toujours lire et écrire. Il journalise
une ligne au démarrage et signale le fournisseur manquant dans `EntryDescription.error()`
lorsqu’il doit décrire une valeur. Le serveur et la console incluent déjà ce module.

Le cœur détecte les valeurs scellées avant le rendu. Sur un membre sans les clés,
la liste affiche `(encrypted)` et une clé protégée reste représentée par son HMAC.

Les commandes `info` et `apps` utilisent le même rendu texte et JSON dans
[`legio-server`](../legio-server/README.fr.md) et [`legio-console`](../legio-console/README.fr.md).
`Reports.mapNames` prépare les noms pour la complétion après filtrage des droits de lecture.

`FileDownload` sert les téléchargements HTTP des deux consoles en utilisant le même canal
pour déterminer la taille et lire les données.

`network.js` affiche la vue locale et les placements. Sur demande, `NetworkProbe` appelle
`LegioNode.probe` sur les membres sélectionnés et renvoie le même rapport aux deux consoles.
[`flow.js`](../docs/guides/observatory-flux.fr.md) utilise les compteurs TCP et les relevés
de `LegioNode.keyActivity` pour afficher le suivi d’une clé dans ces deux interfaces.

`Setting` et `LauncherOptions` définissent les options de `legio-server` et `legio-console` et leur aide
(voir [Configuration](../docs/reference/configuration.fr.md#configuration)). Une nouvelle variable du membre doit entrer dans
`Setting.MEMBER` : un test le vérifie.

Ce module interne dépend de [`legio-core`](../legio-core/README.fr.md), de
[`legio-metrics`](../legio-metrics/README.fr.md), de Picocli et du module `jdk.httpserver` du JDK.
Le client HTTP natif n’embarque pas ce module.
