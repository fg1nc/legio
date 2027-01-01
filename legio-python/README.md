<!-- Keep in sync with README.fr.md. -->

# legio-python

[Français](README.fr.md)

To **call Legio from a Python application**, use the
[Python HTTP client](../clients/python/README.md). The Java module described here is for
**running scripts on the members of the cluster**.

Python scripts run by the `ClusterExecutor`, on the member of your choice. Two adapters of
the `io.fginc.legio.spi.TaskRuntime` interface of the core:

| Class | Engine | Input of the script | Result |
|---|---|---|---|
| `GraalPython` | GraalPy, in the JVM, a new interpreter per script | the `payload` variable: the input decoded as UTF-8 | the text of the last expression |
| `ArrowPython` | one CPython process per call | the `table` variable: a PyArrow table read from the Arrow IPC stream received | the PyArrow table assigned to `result`, as an Arrow IPC stream (`byte[]`) |

- **Depends on**: [`legio-core`](../legio-core/README.md) (exposed as `api`) and GraalVM Polyglot 25.0.5.1 (`graalpy` in `gradle/libs.versions.toml`);
  Gradle supplies the GraalPy environment (`python-community`, which is heavy) at runtime. `ArrowPython`
  uses no Java library but requires an external CPython. Module `io.fginc.legio.python`.
- Put it **on each member that runs** these scripts. Reserve them for trusted code:
  the script has the rights of the process.

## Usage

Use the [version of the cluster](../docs/REFERENCE.md#gradle-dependency-and-publishing).

```kotlin
dependencies { implementation("io.fginc.legio:legio-python:$legioVersion") }
```

```java
var script = Mandatum.script(new GraalPython(), "sum(range(int(payload)))", "7".getBytes(UTF_8));
String valeur = legio.executor().submitToMember(autre, script).join();     // "21"
```

With Arrow, the first script produces a table and the second one consumes it, from member to member:

```java
var producteur = Mandatum.script(new ArrowPython(), "result = pa.table({'n': np.arange(7)})", new byte[0]);
byte[] table = legio.executor().submitToMember(a, producteur).join();
var somme = Mandatum.script(new ArrowPython(), "result = pa.table({'total': [table.to_pandas()['n'].sum()]})", table);
```

The Arrow script has `pa` (pyarrow), `pd` (pandas) and `np` (numpy) available. Without input, `table` is an
empty table. A nonzero exit code of the process becomes an `IOException` that carries its error output.

GraalPy displays `sun.misc.Unsafe` warnings at the first script:
they come from Truffle and have no effect.

## Configuration

| Variable | Default | Effect |
|---|---|---|
| `LEGIO_PYTHON` | `python3` | CPython interpreter of `ArrowPython`, with `numpy`, `pandas` and `pyarrow` installed |

`ArrowPython` starts the interpreter in isolated mode (`python3 -I`: neither the current directory, nor the
`PYTHON*` variables, nor the packages of the user are on its path), in a private temporary directory, with
an environment reduced to `PATH`, `HOME`, `LANG`, `LC_*`, `TZ` and the temporary directories:
no `LEGIO_*` setting and no secret of the node reaches it. Install the packages for
the interpreter itself (system or virtual environment), not with `pip install --user`.

Example of an environment with uv, from the root of the repository (the same as for the demo, see
[CPython and Arrow](../docs/examples/demos.md#cpython-and-arrow)):

```sh
uv venv --python 3.13 build/python
uv pip install --python build/python/bin/python numpy pandas pyarrow
export LEGIO_PYTHON="$PWD/build/python/bin/python"
```

## See also

[Reference](../docs/reference/compute.md#code-and-languages) · [ARCHITECTURE.md](../docs/ARCHITECTURE.md) ·
demos of [`legio-examples`](../legio-examples/README.md): `python` (`./gradlew demo -Pdemo=python`) and
`arrow`.
