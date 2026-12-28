# Build quotidien

Le statut obligatoire `build` reste présent sur les PR, dans la file de fusion et sur
`main`. Les suites Python des scripts de CI et de livraison tournent à chaque fois.
Le workflow de modularité garde ses propres déclencheurs.

Dans la file de fusion, `build` compile seulement le code et les tests (`./gradlew testClasses`).
Les tests ont réussi sur la PR et repassent sur `main` après la fusion. Si deux PR compatibles à la
compilation se gênent à l’exécution, c’est donc le build de `main` qui le montre.

## Documentation seule

Sur une PR et dans la file de fusion, `daily.py docs` compare le résultat de fusion avec
son premier parent, qui doit correspondre au SHA de base de l’événement. Seuls `README.md`,
`ARCHITECTURE.md`, `CHANGELOG.md` et `ROADMAP.md` à la racine et les fichiers Markdown sous
`docs/` sont admis.
Dans ce cas, le job contrôle le diff, puis évite de répéter le build Gradle.
Un déplacement est traité comme une suppression et un ajout. Un diff vide, une base
inconnue, un changement mixte ou un fichier de module conservent le build complet.
Par exemple, la galerie utilise `legio-examples/README.md` pendant la construction.

Le push sur `main` exécute toujours la commande Gradle habituelle, y compris pour la
documentation. Les simulations, le TCK et les tests des exemples
gardent leur périmètre antérieur.

## Mesurer le résultat

Dans le résumé Actions, les 15 durées JUnit les plus longues incluent les rapports
restaurés. Une durée restaurée date de l’exécution initiale. Vérifier `FROM-CACHE`
dans la sortie Gradle avant d’attribuer ce coût au job courant. Comparer séparément
l’attente d’une machine, le transfert du cache et l’exécution du build.

Pour chronométrer de nouveau les tests de certificats sans réutiliser leurs résultats,
lancer sous JDK 25 dans chaque révision sur la même machine :

```sh
./gradlew :legio-core:test --tests '*TlsPemTest' --tests '*TlsReloadTest' --rerun
python3 -B scripts/ci/daily.py timings
```
