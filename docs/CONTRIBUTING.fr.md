<!-- À garder synchronisé avec CONTRIBUTING.md. -->

# Contribuer à Legio

[English](CONTRIBUTING.md) · [Démarrage rapide](../README.fr.md) · [Référence](REFERENCE.fr.md)

Pour essayer Legio, vous n’avez rien à compiler : le [démarrage rapide](../README.fr.md#démarrer)
utilise les images et les archives publiées. Ce guide s’adresse à qui modifie le code ou la documentation.

Pour un défaut ou une idée, ouvrez d’abord une issue. Signalez une faille de sécurité par
l’onglet Security du dépôt, sans issue publique.

Utilisez des données fictives dans les exemples. Avant de publier un extrait de journal ou une capture,
masquez les identifiants, les adresses internes et les chemins personnels. Gardez les jetons et les
clés hors du dépôt, y compris dans les exemples de configuration.

## Construire depuis les sources

Il faut Git et un Java, version 8 ou plus récente, pour démarrer Gradle. Le build tourne sur Java 25 :
Gradle prend le JDK 25 de `JAVA_HOME`, sinon un autre déjà installé, sinon il télécharge Temurin 25 dans
`~/.gradle/jdks`. Le wrapper télécharge aussi les outils du projet au premier lancement.
Docker sert seulement à l’[image locale](#image-docker-et-cluster-de-trois-nœuds) et au
[banc de pannes](REFERENCE.fr.md#banc-de-pannes-réelles).

```sh
git clone https://github.com/fg1nc/legio.git
cd legio
java -version             # 8 ou plus récent
./gradlew build           # compile et lance les tests de cluster, réels et simulés sur les graines 1 à 5
```

Sous Windows, le wrapper est `gradlew.bat`.

### Lanceurs dans le PATH

`./gradlew devInstall` lance `installDist` pour les cinq applications. Dans `~/.local/bin`
(ou le répertoire donné par `-PbinDir=<répertoire>`), la tâche crée des liens symboliques sous
macOS et Linux et des fichiers `.cmd` sous Windows. Elle avertit si le répertoire est absent du PATH.

| Commande | Module | Rôle |
|---|---|---|
| `legio-server` | `legio-server` | un nœud serveur, API HTTP |
| `legio-console` | `legio-console` | la console interactive (un nœud elle aussi) |
| `legio-demo [<nom>\|all\|--web]` | `legio-examples` | liste ou lance les démos ou leur galerie locale |
| `legio put\|get\|del\|info …` | `legio-cli` | la [ligne de commande](REFERENCE.fr.md#ligne-de-commande), en JVM (le binaire natif se construit à part) |
| `legio-chaos <scénario> <durée> <graine>` | `legio-chaos` | scénarios de chaos ; l'image `legio-server` doit exister (`./gradlew :legio-server:jibDockerBuild`) |

Les commandes pointent vers la copie de travail où la tâche a été lancée. Après un `git pull`,
relancez `devInstall`. Depuis un autre worktree, la tâche redirige les commandes vers celui-ci.
Elle refuse de remplacer un fichier étranger ou un `.cmd` modifié. `./gradlew devUninstall` retire
uniquement les lanceurs reconnus. Réutilisez le même `-PbinDir` si vous en avez choisi un.

Les commandes utilisent le JDK du build, quels que soient `JAVA_HOME` et le PATH. Si ce JDK a disparu,
elles prennent `JAVA_HOME`, puis le PATH, et refusent un Java antérieur à 25.

`./gradlew devInstall -Pnative` utilise le binaire natif de `legio` (GraalVM nécessaire, voir
[`legio-cli`](../legio-cli/README.fr.md)) et les versions de `legio-server` et `legio-console` avec leur
propre Java. Sous Windows, ces trois commandes lancent les `.exe`. `legio-demo` et `legio-chaos`
continuent à utiliser le JDK du build.

Une fois les lanceurs installés, la section [Essayer](REFERENCE.fr.md#essayer) de la référence décrit
la console et ses commandes.

### Lancer sans installer

```sh
./gradlew :legio-server:run                 # un serveur, API HTTP sur 8080 ou le port libre suivant
./gradlew console                           # la console, sans édition de ligne
./gradlew demo                              # la liste des démos ; -Pdemo=<nom> en lance une
```

`./gradlew console` s'exécute dans le dossier d'où Gradle est lancé. Le
[catalogue des démos](examples/demos.fr.md) décrit chacune d’elles.

### Sous Windows

Windows est pris en charge [pour le développement, pas pour la production](reference/windows.fr.md).

Les fichiers `.cmd` lancent les `.bat` de `installDist` depuis cmd ou PowerShell, sans droits
administrateur ni mode développeur. Exemple dans PowerShell pour la session en cours :

```powershell
$bin = "$HOME\.local\bin"
.\gradlew.bat devInstall "-PbinDir=$bin"
$env:Path = "$bin;$env:Path"
legio --version
.\gradlew.bat devUninstall "-PbinDir=$bin"
```

Depuis le dépôt, les scripts de `scripts\windows\` compilent ce qu'il faut au premier lancement
et trouvent un Java installé pour démarrer Gradle si `JAVA_HOME` est vide.

| Script | Rôle |
|---|---|
| `legio-server.bat` | un nœud serveur dans la fenêtre courante (Ctrl-C l'arrête proprement) |
| `legio-cluster.bat [N] [console]` | N serveurs (3 par défaut), chacun dans sa fenêtre, puis la console si demandée |
| `legio-console.bat` | la console interactive |

`set LEGIO_BUILD=1` recompile avant le lancement ; les autres `LEGIO_*` s'appliquent comme ailleurs.
Windows réserve au démarrage des plages de ports UDP (Hyper-V, WSL, Docker :
`netsh int ipv4 show excludedportrange protocol=udp`) et le port multicast 54327 y tombe souvent :
le nœud s'arrête alors sur `Cannot start discovery: Address already in use`. Les scripts
choisissent dans ce cas un autre port, le même pour tous les nœuds de la machine ; un nœud d'une
autre machine doit recevoir le même `LEGIO_MULTICAST_PORT` (ou passer par `LEGIO_SEEDS`).

### Image Docker et cluster de trois nœuds

```sh
./gradlew :legio-server:jibDockerBuild               # image locale legio-server:latest
export LEGIO_CLUSTER_SECRET="$(openssl rand -base64 32)"   # exigé : les nœuds sont sur un réseau Docker
docker compose -f docker/compose.yaml up -d          # 3 nœuds
curl -X PUT --data monde localhost:<port>/maps/demo/bonjour
curl localhost:<port d'un autre nœud>/maps/demo/bonjour
```

`docker compose -f docker/compose.yaml port --index 1 node 8080` donne le port du premier nœud.
Pour un cluster Kubernetes, `./gradlew :legio-server:jib --image=<registre>/legio-server:<tag>`
pousse l’image vers votre registre (voir [Kubernetes](REFERENCE.fr.md#kubernetes)).

### Archives avec Java inclus

`./gradlew :legio-server:packageArchive :legio-console:packageArchive` construit les archives du système
courant dans `build/package`. Le JDK qui lance Gradle est celui du paquet, avec tous ses modules sauf `jdk.jlink`
et `jdk.jpackage` : une application déployée peut ainsi utiliser tout Java.

## Comment Legio est écrit

La plus grande partie du code, des tests et de la documentation est écrite avec des agents d’IA, surtout Claude Code.
Vincent Wiencek dirige ce travail et décide de ce qui est construit, fusionné et publié. Un commit écrit avec un agent
le cite dans une ligne `Co-Authored-By`.

Jugez Legio sur ce que vous pouvez relancer :

- `./gradlew build` compile tout, teste de vrais clusters et joue des pannes simulées sur des graines fixes ;
- chaque nuit, [d’autres simulations](#rejouer-une-simulation) tournent sur `main`, et un échec donne la graine qui le rejoue ;
- le [journal des versions](CHANGELOG.fr.md) cite les défauts trouvés, pertes de données comprises.

## Proposer un changement

1. Créez une branche depuis `main`.
2. Écrivez le changement avec un test qui échoue sans lui.
3. Lancez les contrôles ci-dessous.
4. Ouvrez une PR et remplissez le [modèle](../.github/pull_request_template.md).

```sh
./gradlew spotlessApply   # met le code au format
./gradlew build           # compile, teste et lance les contrôles
```

`build` joue aussi les simulations sur les graines 1 à 5. Le code Java est formaté par
[Spotless](https://github.com/diffplug/spotless) avec Palantir Java Format (indentation de 4 espaces,
120 colonnes). Un code non formaté fait échouer `build`.

### Contrôles d’une PR

Ils tournent sur les machines de GitHub.

| Contrôle | Ce qu’il vérifie |
| --- | --- |
| [`build`](../.github/workflows/build.yml) | La compilation et les tests, sans les simulations, les démos ni le TCK JCache. D’autres contrôles s’ajoutent selon les fichiers modifiés. Les tests se répartissent sur cinq machines, dans les jobs `tests (…)`. |
| [`modularity-review`](../.github/workflows/modularity-review.yml) | Les cinq réponses du modèle de PR quand le cœur ou l’API change |

Une fois la PR approuvée, elle passe par la file de fusion : GitHub la recompile sur la dernière version
de `main`. Si elle sort de la file, son historique en donne la raison.

### Documentation

Les pages sont dans `docs/` : celles du projet à sa racine, puis `guides/`, `reference/`, `examples/` et
`guidelines/`. Seul le README reste à la racine du dépôt. Le README d’un module, d’un client ou d’un
ensemble de scripts reste à côté de son code.

Une page, ce sont deux fichiers côte à côte : `nom.md` en anglais et `nom.fr.md` en français. Modifiez
les deux dans la même PR. `build` échoue quand un lien relatif ou
une ancre ne mène nulle part, ou quand les deux fichiers d’une page n’ont plus les mêmes titres,
blocs de code, lignes de tableau et liens.

Le site de documentation lit les listes plus strictement que GitHub, et `build` échoue sur une liste
que le site afficherait autrement. Dans un élément de liste, indentez de quatre espaces par niveau
une liste imbriquée, un bloc de code ou un paragraphe qui suit une ligne vide. Laissez une ligne vide
avant une liste, et avant l’élément qui suit un tel bloc.

```sh
python3 scripts/ci/docs_links.py   # liens, ancres, anglais et français alignés
python3 build_public_docs.py       # construit le site, demande mkdocs-material
```

### Rejouer une simulation

Les simulations font tomber des membres et coupent le réseau de façon reproductible. [Nightly](../.github/workflows/nightly.yml)
en joue davantage sur `main`, avec des graines fixes et des graines tirées de la date. Chaque
week-end, la campagne complète ajoute les démos, le TCK JCache, PostgreSQL, les autres systèmes
et les [essais de mise à jour](../scripts/qualification/upgrade/README.fr.md).
Un échec donne sa graine et la commande qui la rejoue seule, par exemple

```sh
./gradlew :legio-core:simTest --tests 'io.fginc.legio.sim.MapRetrySimulationTest.xxx' -Dlegio.sim.seed=20261223417
```

`-Dlegio.sim.firstSeed=F -Dlegio.sim.seeds=N` relance toute une plage, de F à F + N − 1.
Pour rejouer les tests de redémarrage sur disque et de reprise, lancez
`python3 -B scripts/ci/recovery.py` sur Linux avec Java 25.

### Dépendances

`./gradlew dependencyUpdates` recherche les versions stables de tous les modules. Le
[plugin Gradle Versions](https://plugins.gradle.org/plugin/io.github.ben-manes.versions) produit
`build/dependencyUpdates/report.txt` et `build/dependencyUpdates/report.json`, sans modifier de
dépendance. Pour rafraîchir les métadonnées en cache, ajoutez `--refresh-dependencies`.

Pour comparer les dépendances d’exécution et de test aux avis de sécurité connus, suivez le
[contrôle local avec OSV](guidelines/osv.fr.md). Il inclut les versions transitives résolues par Gradle.

Les actions GitHub sont épinglées par SHA. Le wrapper Gradle vérifie l’empreinte SHA-256 de sa
distribution et l’image de base de `legio-server` est désignée par son empreinte. Dependabot propose
les mises à jour chaque semaine, sauf celle de l’image de base (commande en commentaire dans
`legio-server/build.gradle.kts`).

### Community sans rien de privé

`./gradlew checkCommunity`, lancé par `check`, refuse une dépendance prise ailleurs que sur un dépôt public et un
module absent de [Community](COMMUNITY.fr.md#modules). Après un changement du build ou avant une livraison,
`python3 -B scripts/ci/community.py` refait la preuve entière depuis un dossier vierge, puis sans réseau. Comptez
quelques minutes et l’espace de toutes les dépendances, libéré à la fin.

### Messages entre membres

Les membres ne parlent qu’à des membres de même `ClusterProtocol.NUMBER`. Augmentez-le de un, une fois par version, dès que
la version ajoute ou change un message, un champ, un type de message ou une commande CP, même à la fin d’un message. Une
version qui garde le numéro promet que ses membres peuvent remplacer ceux de la précédente un par un : prouvez-le avec
`python3 scripts/qualification/upgrade/upgrade.py`.

### Modularité

`./gradlew checkModularity` applique les [règles communes](../gradle/modularity.gradle.kts) à chaque
sous-projet Java, y compris les nouveaux. La tâche fait partie de `check`, donc aussi de `build`.
Elle analyse avec [ArchUnit](https://www.archunit.org/) les classes compilées de `main`. Les autres
jeux de sources, dont les tests et les bancs de mesure, restent hors de ce contrôle.

- Seul `legio-core` peut définir ou utiliser des classes sous `io.fginc.legio.internal`.
- Sur les chemins de compilation et d’exécution de production de `legio-core` et `legio-api`,
  une seule dépendance est admise, de `legio-core` vers `legio-api`. Les artefacts transitifs
  et les dépendances locales sont également vérifiés.
- La [liste de référence](../gradle/core-surface.txt) recense les types publics, y compris les types
  imbriqués, de `io.fginc.legio`, `io.fginc.legio.api`, `io.fginc.legio.spi`, `io.fginc.legio.engine` et `io.fginc.legio.api.protocol`.
  Elle suit les méthodes publiques déclarées dans les trois derniers paquets et sur `LegioNode`,
  `Legio`, `Services`, `MemberContext` et ses types imbriqués, `MemberStructures`, `MemberConsensus`,
  `MapQueries`, `MapQueries.Client`,
  `CpSnapshot.Monitor`, `ServiceMaps`, `TypeChecks`, `ClusterInfo.Renderer`, `JvmInfo.Sampler` et les contrats
  `Option`, `Options`, `ServiceEnvironment` et `StoragePolicy` de `LegioConfig`. Le relevé inclut
  les paramètres et le retour, avec leurs arguments génériques.
- Le contrôle recense aussi les types de premier niveau des paquets `io.fginc.legio.engine`,
  `io.fginc.legio.api.protocol` et des couches internes `collections`, `compute`, `crypto`, `dataset`, `files`,
  `nearcache`, `persistence`, `query`, `raft` et `stream`, ainsi que les accès directs aux API HTTP, JDBC
  et de gestion JVM surveillées du JDK.

Un ajout ou une entrée périmée fait échouer le contrôle. Chaque module écrit son relevé dans
`build/reports/modularity/surface.txt` sous son propre répertoire. Pour examiner les deux relevés
même si le contrôle échoue, lancer depuis la racine du dépôt

```sh
./gradlew --continue :legio-core:checkModularity :legio-api:checkModularity
cat legio-core/build/reports/modularity/surface.txt legio-api/build/reports/modularity/surface.txt \
  | LC_ALL=C sort | diff -u gradle/core-surface.txt -
```

Retirer les entrées supprimées pour empêcher leur retour. Avant tout ajout, privilégier un
module séparé et justifier chaque exception selon le [guide de modularité](guidelines/modularity.fr.md).
Le contrôle ne modifie jamais la référence. Les tests d’architecture du cœur complètent ce contrôle
en vérifiant les couches, les cycles et les types internes dans les signatures, y compris dans les
génériques. Voir la [section 2 de l’architecture](ARCHITECTURE.fr.md#2-couches-et-paquets).

Le contrôle [modularity-review](../.github/workflows/modularity-review.yml) vérifie que les cinq
réponses du [modèle de PR](../.github/pull_request_template.md) sont présentes pour les changements
de `legio-core` ou `legio-api`, tests et documentation compris, et pour un nouveau module.
Une modification de la description relance le contrôle sans nécessiter de commit. La revue
humaine évalue les garanties, la décision d’emplacement et les résultats des tests.
Après le commit, vérifier localement une description enregistrée dans `pr.md` avec la commande suivante.

```sh
python3 -B scripts/ci/modularity_review.py --base "$(git merge-base origin/main HEAD)" --body pr.md
```
