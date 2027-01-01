<!-- À garder synchronisé avec README.md. -->

# legio-examples

[English](README.md)

Une démo courte et lisible par fonction clé de Legio, pour montrer comment s'en servir. Chaque démo
démarre elle-même ses nœuds, montre une fonction, vérifie ce qu'elle affiche, puis arrête ses nœuds.

| Je veux… | Page |
| --- | --- |
| lancer une démo ou parcourir le catalogue | [Démos](../docs/examples/demos.fr.md) ([English](../docs/examples/demos.md)) |
| discuter en temps réel sur trois nœuds | [Rostra](../docs/examples/rostra.fr.md) ([English](../docs/examples/rostra.md)) |
| appeler un serveur sans JVM côté client | [Clients HTTP](../docs/examples/http-clients.fr.md) ([English](../docs/examples/http-clients.md)) |

```bash
./gradlew demo                      # liste les démos par thème (ou ./gradlew :legio-examples:run)
./gradlew demo -Pdemo=redundancy    # lance une démo
```

Ce module contient le code des démos, leur lanceur (`Demos`, commande `legio-demo`) et la galerie
web locale (`DemoWeb`). La suite de cette page s'adresse à qui ajoute ou modifie une démo.

Tout passe par le logger (slf4j, rendu par Logback selon `src/main/resources/legio-examples-logback.xml`) : ce que montre la démo, en lignes
simples sur la sortie standard (sans date ni niveau ; un avertissement ou une erreur garde son
niveau) ; les logs des nœuds, sur la sortie d'erreur, avertissements seuls par défaut.

## Ajouter une démo

Chaque fonction clé arrive avec sa démo, dans la même pull request :

1. une classe dans `io.fginc.legio.examples.<domaine>` (un paquet par domaine : `map`, `serial`,
   `cluster`, `files`, `crypto`, `security`, `compute`, `workflow`, `structures`, ou un nouveau), sur le modèle des autres : Javadoc de tutoriel,
   `public static void run(DemoOutput out)`, et `main` qui appelle `Demos.main("<nom>")` ;
2. une ligne dans `Demos.ALL`, à côté des démos du même thème (`DemoTheme`, nom, description d'une ligne, `MaClasse::run`) ;
3. une ligne dans le tableau de ce thème de [`docs/examples/demos.fr.md`](../docs/examples/demos.fr.md#catalogue), au format
   `` | `nom` | `paquet.Classe` | ce qu'elle montre | durée | ``, et sa traduction dans [`demos.md`](../docs/examples/demos.md#catalogue).
   La galerie lit le tableau français : une démo sans ligne, ou une ligne sans démo, l'empêche de démarrer.
   Gardez l'ordre de `Demos.ALL` : `DemosTest` compare les deux ;
4. un titre français court dans `titles` de `src/main/resources/gallery/gallery.js`.

Le test `DemosTest` exécute chaque démo de `Demos.ALL` : rien d'autre à écrire.

Règles (vérifiées par `ExamplesArchitectureTest` quand c'est possible) :

- **API publique seulement** : `io.fginc.legio`, `io.fginc.legio.api` et `io.fginc.legio.spi`, jamais `io.fginc.legio.internal`.
- **Tout passe par le logger** : ce qu'on montre par `DemoOutput` (`step` pour une étape,
  `println`, `printf`), qui écrit dans le logger slf4j `io.fginc.legio.examples` ; jamais `System.out`
  ni `System.err`, même pour la liste des démos. Le test lit ce logger.
- **Ce qu'on affiche est vérifié** : `Expect.that(condition, "ce qui doit arriver")` là où la démo dit
  au lecteur ce qu'il doit voir, pour que le test échoue si Legio cesse de le faire.
- **Attendre une condition, jamais un temps fixe** : `cluster.awaitMembers(…)`,
  `DemoCluster.awaitRedundancy(…)`, `Await.until(…)` (30 s au plus) ; une démo reste rapide sur une
  machine libre et juste sur une machine chargée.
- **Quelques secondes au plus** par démo.

Outils communs, dans `io.fginc.legio.examples` :

| Classe | Rôle |
|---|---|
| `DemoCluster` | Les nœuds d'une démo : `withSlots(n)`, `start(i)`, `start(i, config -> …)` pour un réglage propre au nœud, `startInChildJvm(i)`, `awaitMembers`, `awaitRedundancy` ; `close()` arrête tout. Détection des pannes en 1 s environ (5 s par défaut) |
| `ChildNode` | Un nœud dans une JVM à part, même classpath : `kill()` le tue comme une machine qui plante (`kill -9`), seul moyen de le faire avec l'API publique. Il s'arrête de lui-même si la démo meurt |
| `Await`, `Expect` | Attendre une condition, vérifier ce qu'on montre |
| `DemoOutput` | Ce que montre la démo, par le logger `io.fginc.legio.examples` (une ligne simple, le niveau seulement pour un avertissement ou une erreur) |

## Pas encore de démo

- **Simulation déterministe** (une coupure réseau rejouée à partir d'une graine) : le testkit
  `io.fginc.legio.sim` vit dans les sources de test de `legio-core` et s'appuie sur des classes internes ;
  il n'est pas publié. Sa démo viendra avec le module `legio-testkit` (voir ARCHITECTURE.md, §10).
