<!-- À garder synchronisé avec README.md. -->

# legio-python

[English](README.md)

Pour **appeler Legio depuis une application Python**, utilisez le
[client Python HTTP](../clients/python/README.fr.md). Le module Java décrit ici sert à
**exécuter des scripts sur les membres du cluster**.

Des scripts Python exécutés par le `ClusterExecutor`, sur le membre de votre choix. Deux adaptateurs de
l'interface `io.fginc.legio.spi.TaskRuntime` du cœur :

| Classe | Moteur | Entrée du script | Résultat |
|---|---|---|---|
| `GraalPython` | GraalPy, dans la JVM, un interpréteur neuf par script | la variable `payload` : l'entrée décodée en UTF-8 | le texte de la dernière expression |
| `ArrowPython` | un processus CPython par appel | la variable `table` : une table PyArrow lue du flux IPC Arrow reçu | la table PyArrow affectée à `result`, en flux IPC Arrow (`byte[]`) |

- **Dépend de** : [`legio-core`](../legio-core/README.fr.md) (exposé en `api`) et GraalVM Polyglot 25.0.5.1 (`graalpy` dans `gradle/libs.versions.toml`) ;
  l'environnement GraalPy (`python-community`, lourd) est fourni à l'exécution par Gradle. `ArrowPython`
  n'utilise aucune bibliothèque Java mais exige un CPython extérieur. Module `io.fginc.legio.python`.
- À mettre **sur chaque membre qui exécute** ces scripts. Réservez-les à du code de confiance :
  le script a les droits du processus.

## Utilisation

Utilisez la [version du cluster](../docs/REFERENCE.fr.md#dépendance-gradle-et-publication).

```kotlin
dependencies { implementation("io.fginc.legio:legio-python:$legioVersion") }
```

```java
var script = Mandatum.script(new GraalPython(), "sum(range(int(payload)))", "7".getBytes(UTF_8));
String valeur = legio.executor().submitToMember(autre, script).join();     // "21"
```

Avec Arrow, le premier script produit une table et le second la consomme, de membre à membre :

```java
var producteur = Mandatum.script(new ArrowPython(), "result = pa.table({'n': np.arange(7)})", new byte[0]);
byte[] table = legio.executor().submitToMember(a, producteur).join();
var somme = Mandatum.script(new ArrowPython(), "result = pa.table({'total': [table.to_pandas()['n'].sum()]})", table);
```

Le script Arrow dispose de `pa` (pyarrow), `pd` (pandas) et `np` (numpy). Sans entrée, `table` est une
table vide. Un code de sortie non nul du processus devient une `IOException` portant sa sortie d'erreur.

GraalPy affiche des avertissements `sun.misc.Unsafe` au premier script :
ils viennent de Truffle et sont sans effet.

## Configuration

| Variable | Défaut | Effet |
|---|---|---|
| `LEGIO_PYTHON` | `python3` | Interpréteur CPython de `ArrowPython`, avec `numpy`, `pandas` et `pyarrow` installés |

`ArrowPython` lance l'interpréteur isolé (`python3 -I` : ni le répertoire courant, ni les variables
`PYTHON*`, ni les paquets de l'utilisateur sur son chemin), dans un répertoire temporaire privé, avec
un environnement réduit à `PATH`, `HOME`, `LANG`, `LC_*`, `TZ` et aux répertoires temporaires :
aucun réglage `LEGIO_*` ni aucun secret du nœud ne lui parvient. Installez les paquets pour
l'interpréteur lui-même (système ou environnement virtuel), pas avec `pip install --user`.

Exemple d'environnement avec uv, depuis la racine du dépôt (le même que pour la démo, voir
[CPython et Arrow](../docs/examples/demos.fr.md#cpython-et-arrow)) :

```sh
uv venv --python 3.13 build/python
uv pip install --python build/python/bin/python numpy pandas pyarrow
export LEGIO_PYTHON="$PWD/build/python/bin/python"
```

## Voir aussi

[Référence](../docs/reference/compute.fr.md#code-et-langages) · [ARCHITECTURE.md](../docs/ARCHITECTURE.fr.md) ·
démos de [`legio-examples`](../legio-examples/README.fr.md) : `python` (`./gradlew demo -Pdemo=python`) et
`arrow`.
