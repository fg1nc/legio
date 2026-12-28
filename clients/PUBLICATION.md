# Préparer la distribution Python

La version de `legio-client` suit celle de Legio dans `gradle.properties`. Le script
`./release` prépare les deux versions ensemble. Pour un tag manuel, le workflow passe le
même numéro à Gradle et au build Python via `LEGIO_BUILD_VERSION`. Aucune modification du fichier
`pyproject.toml` n’est nécessaire.

| Révision de Legio | Version du paquet Python |
| --- | --- |
| Correctif `v1.2.1` | `1.2.1` |
| Développement `1.6.0-SNAPSHOT` | `1.6.0.dev0` |
| Release `v1.6.0` | `1.6.0` |
| Développement suivant `1.7.0-SNAPSHOT` | `1.7.0.dev0` |

Ces versions illustrent le mécanisme. Les builds d’un même SNAPSHOT partagent leur numéro.
Pour remplacer un tel build, utilisez `pip install --force-reinstall` avec la wheel choisie.
L’archive source conserve la version dans `PKG-INFO` pour reconstruire la wheel hors du dépôt.

Le paquet contient les deux clients Python, Nuntius et HTTP v1. La distribution source inclut aussi sa documentation
et ses tests. Le serveur et le module Java `legio-python` n’en font pas partie.

## Vérification sans publication

Depuis la racine du dépôt, avec Python 3.10+ et un répertoire de sortie neuf :

```sh
python3 -m venv build/packaging
build/packaging/bin/python -m pip install build twine
build/packaging/bin/python -m build --outdir "$PWD/build/python-dist" clients/python
build/packaging/bin/python -m twine check --strict build/python-dist/*
tar -tzf build/python-dist/*.tar.gz
unzip -l build/python-dist/*.whl
python3 -m venv build/client
build/client/bin/python -m pip install --no-index build/python-dist/*.whl
build/client/bin/python -I -m unittest discover -s clients/python/tests -v
```

Avec le JDK 25, vérifiez aussi la parité avec le client Java et les échanges avec un serveur
isolé. La première commande Python compare les requêtes et les résultats des deux clients sur
un serveur de test. Elle échoue si une opération de `Legio`, `LegioMap`, `Nuntius` ou de ses vues manque dans
les scénarios. Elle vérifie aussi que chaque méthode publique des vues Python testées a
un scénario Java et qu’une nouvelle interface renvoyée par l’API Java a ses propres cas.
Les flux sont vérifiés sur une connexion réelle. La seconde commande lance puis arrête
un véritable serveur local sur un port libre.

```sh
./gradlew :legio-nuntius:classes :legio-server:installDist
build/client/bin/python -I clients/parity/check.py
build/client/bin/python -I clients/parity/server.py -v
```

Pour vérifier aussi la résolution Maven et Gradle sur Java 21, indiquez le dossier du JDK 21
dans `JAVA_HOME_21_X64`. Gardez le JDK 25 actif pour le serveur. Seul un dépôt local est utilisé
pour les artefacts Legio.

```sh
./gradlew :legio-api:publishLegioPublicationToStagingRepository :legio-nuntius:publishLegioPublicationToStagingRepository
LEGIO_PYTHON=build/client/bin/python bash clients/parity/consumer/verify.sh
```

Pour tester avec un serveur existant, suivez le [guide des clients](README.md#essayer-en-local)
puis lancez `build/client/bin/python -I clients/example_client.py`.

Le workflow GitHub Actions **Python client** vérifie le paquet sur les PR concernées et
prépare l’artefact lors des changements de version sur `main`. Le workflow **Release**
vérifie la correspondance avec le tag et joint la wheel et les sources à la release GitHub
avec leurs empreintes dans `SHA256SUMS`. En
déclenchement manuel, laissez `publish_version` vide pour obtenir uniquement l’artefact
`python-client`. Vérifiez les deux archives avant de les publier.

## Première publication sur PyPI

1. Vérifiez la disponibilité du nom `legio-client`.
   Le nom `legio` désigne un autre projet.
2. Dans GitHub, configurez l’environnement `pypi` pour la branche `main` et limitez les
   autorisations de déploiement. Dans PyPI, ajoutez un
   [Trusted Publisher en attente](https://docs.pypi.org/trusted-publishers/creating-a-project-through-oidc/)
   pour `legio-client`, propriétaire `fg1nc`, dépôt `legio`, workflow `python-client.yml`,
   environnement `pypi`. Aucun jeton permanent n’est nécessaire.
3. Lancez **Python client** sur `main`. Dans
   `publish_version`, indiquez le numéro stable sans le préfixe `v`, par exemple `1.6.0`.
   Le workflow récupère les deux archives de la release GitHub correspondante, vérifie
   leurs empreintes et transmet ces fichiers au job de publication. Seul ce job dispose
   de l’autorisation OIDC. Une version de développement est refusée.
4. Après publication, vérifiez l’installation dans un environnement vierge avec
   `python -m pip install legio-client==1.6.0` en adaptant la version, puis relancez l’exemple.
