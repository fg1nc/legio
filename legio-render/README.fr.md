<!-- À garder synchronisé avec README.md. -->

# Rendus de commandes · Java 21

[English](README.md)

`io.fginc.legio:legio-render` transforme les résultats de l’API portable en texte ou en JSON.
Il utilise [legio-operations-api](../legio-operations-api/README.fr.md), qui apporte [legio-api](../legio-api/README.fr.md).
La CLI et les rapports du serveur l’incluent à l’exécution. Nuntius et le moteur de stockage
peuvent utiliser l’API sans lui.

Importez `ComputeLines`, `MapLines` et `ServiceLines` depuis `io.fginc.legio.operations`.
Alignez les versions des deux modules sur celle de `legio-api`.

```kotlin
implementation("io.fginc.legio:legio-operations-api:$legioVersion")
runtimeOnly("io.fginc.legio:legio-render:$legioVersion")
```

Le JDK charge les trois fournisseurs via `ServiceLoader`, sur le chemin des classes
ou des modules. Un assemblage en JAR unique doit conserver les fichiers
`META-INF/services`. Si le fournisseur manque, le premier appel de rendu indique
la dépendance à ajouter. Les opérations sur les maps n’utilisent pas ces fournisseurs.

`./gradlew :legio-render:check` vérifie les sorties, l’API seule et le chargement JPMS.
