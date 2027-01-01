<!-- Keep in sync with CONTRIBUTING.fr.md. -->

# Contributing to Legio

[Français](CONTRIBUTING.fr.md) · [Quickstart](../README.md) · [Reference](REFERENCE.md)

To try Legio you have nothing to compile: the [quickstart](../README.md#get-started) uses the published
images and archives. This guide is for people who change the code or the documentation.

For a defect or an idea, open an issue first. Report a security vulnerability through the Security
tab of the repository, not in a public issue.

Use made-up data in the examples. Before you publish a log extract or a screenshot, hide the
identifiers, the internal addresses and the personal paths. Keep tokens and keys out of the
repository, including in configuration examples.

## Build from source

You need Git and a Java, version 8 or newer, to start Gradle. The build runs on Java 25: Gradle takes
the JDK 25 of `JAVA_HOME`, or else another one already installed, or else downloads Temurin 25 into
`~/.gradle/jdks`. The wrapper also downloads the project’s tools on the first run.
Docker is only needed for the [local image](#docker-image-and-a-three-node-cluster) and the
[fault bench](REFERENCE.md#real-failure-bench).

```sh
git clone https://github.com/fg1nc/legio.git
cd legio
java -version             # 8 or newer
./gradlew build           # compiles and runs the cluster tests, real ones and simulated ones on seeds 1 to 5
```

On Windows, the wrapper is `gradlew.bat`.

### Launchers in the PATH

`./gradlew devInstall` runs `installDist` for all five applications. It creates symbolic links on
macOS and Linux and `.cmd` files on Windows in `~/.local/bin` (or `-PbinDir=<directory>`).
It warns if the directory is missing from the PATH.

| Command | Module | Role |
|---|---|---|
| `legio-server` | `legio-server` | a server node, HTTP API |
| `legio-console` | `legio-console` | the interactive console (a node too) |
| `legio-demo [<name>\|all\|--web]` | `legio-examples` | lists or runs the demos or their local gallery |
| `legio put\|get\|del\|info …` | `legio-cli` | the [command line](REFERENCE.md#command-line), on the JVM (the native binary is built separately) |
| `legio-chaos <scenario> <duration> <seed>` | `legio-chaos` | chaos scenarios; the `legio-server` image must exist (`./gradlew :legio-server:jibDockerBuild`) |

Commands point into the checkout where you ran the task. After a `git pull`, rerun `devInstall`.
Running it from another worktree redirects the commands there. It refuses to overwrite an unrelated
file or an edited `.cmd`. `./gradlew devUninstall` removes only recognized launchers. Use the same
`-PbinDir` if you chose one.

The commands use the JDK of the build, whatever `JAVA_HOME` and the PATH say. If that JDK is gone, they
take `JAVA_HOME`, then the PATH, and refuse a Java older than 25.

`./gradlew devInstall -Pnative` uses the native `legio` binary (requires GraalVM, see
[`legio-cli`](../legio-cli/README.md)) and the builds of `legio-server` and `legio-console` with their
own Java. On Windows these three commands run the `.exe` files. `legio-demo` and `legio-chaos`
still use the JDK of the build.

Once the launchers are installed, the [Try it](REFERENCE.md#try-it) section of the reference
describes the console and its commands.

### Run without installing

```sh
./gradlew :legio-server:run                 # one server, HTTP API on 8080 or the next free port
./gradlew console                           # the console, without line editing
./gradlew demo                              # the list of demos; -Pdemo=<name> runs one
```

`./gradlew console` runs in the directory Gradle was started from. The
[demo catalogue](examples/demos.md) describes each demo.

### On Windows

Windows is supported [for development, not for production](reference/windows.md).

The `.cmd` files run the `installDist` batch files from cmd or PowerShell without administrator
rights or Developer Mode. To try them in the current PowerShell session, run

```powershell
$bin = "$HOME\.local\bin"
.\gradlew.bat devInstall "-PbinDir=$bin"
$env:Path = "$bin;$env:Path"
legio --version
.\gradlew.bat devUninstall "-PbinDir=$bin"
```

From the checkout, the scripts in `scripts\windows\` compile what is needed on the first run
and find an installed Java to start Gradle when `JAVA_HOME` is empty.

| Script | Role |
|---|---|
| `legio-server.bat` | a server node in the current window (Ctrl-C stops it cleanly) |
| `legio-cluster.bat [N] [console]` | N servers (3 by default), each in its own window, then the console if asked |
| `legio-console.bat` | the interactive console |

`set LEGIO_BUILD=1` recompiles before the launch. The other `LEGIO_*` variables apply as everywhere else.
At boot, Windows reserves ranges of UDP ports (Hyper-V, WSL, Docker:
`netsh int ipv4 show excludedportrange protocol=udp`) and the multicast port 54327 often falls into one:
the node then stops with `Cannot start discovery: Address already in use`. In that case the scripts
pick another port, the same for every node of the machine. A node on another machine must be given
the same `LEGIO_MULTICAST_PORT` (or use `LEGIO_SEEDS`).

### Docker image and a three-node cluster

```sh
./gradlew :legio-server:jibDockerBuild               # local image legio-server:latest
export LEGIO_CLUSTER_SECRET="$(openssl rand -base64 32)"   # required: the nodes are on a Docker network
docker compose -f docker/compose.yaml up -d          # 3 nodes
curl -X PUT --data world localhost:<port>/maps/demo/hello
curl localhost:<port of another node>/maps/demo/hello
```

`docker compose -f docker/compose.yaml port --index 1 node 8080` prints the port of the first node.
For a Kubernetes cluster, `./gradlew :legio-server:jib --image=<registry>/legio-server:<tag>`
pushes the image to your registry (see [Kubernetes](REFERENCE.md#kubernetes)).

### Archives with Java included

`./gradlew :legio-server:packageArchive :legio-console:packageArchive` builds the archives for the
current system in `build/package`. The JDK that runs Gradle is the one that goes into the package,
with all its modules except `jdk.jlink` and `jdk.jpackage`, so a deployed application can use all of Java.

## How Legio is written

Most of the code, tests and documentation is written with AI agents, mainly Claude Code. Vincent Wiencek directs this
work and decides what is built, merged and released. A commit written with an agent names it in a `Co-Authored-By` line.

Judge Legio on what you can run again:

- `./gradlew build` compiles everything, tests real clusters and plays simulated failures on fixed seeds;
- every night, [more simulations](#replay-a-simulation) run on `main`, and a failure gives the seed that replays it;
- the [changelog](CHANGELOG.md) names the defects found, data losses included.

## Propose a change

1. Create a branch from `main`.
2. Write the change with a test that fails without it.
3. Run the checks below.
4. Open a PR and fill in the [template](../.github/pull_request_template.md).

```sh
./gradlew spotlessApply   # formats the code
./gradlew build           # compiles, tests and runs the checks
```

`build` also plays the simulations on seeds 1 to 5. The Java code is formatted by
[Spotless](https://github.com/diffplug/spotless) with Palantir Java Format (4-space indentation,
120 columns). Unformatted code makes `build` fail.

### Checks on a PR

They run on GitHub’s machines.

| Check | What it verifies |
| --- | --- |
| [`build`](../.github/workflows/build.yml) | Compilation and tests, without the simulations, the demos or the JCache TCK. Other checks are added depending on the files changed. The tests run on five machines, in the jobs `tests (…)`. |
| [`modularity-review`](../.github/workflows/modularity-review.yml) | The five answers of the PR template when the core or the API changes |

Once the PR is approved, it goes through the merge queue: GitHub rebuilds it on the latest version
of `main`. If it leaves the queue, its history gives the reason.

### Documentation

The pages live in `docs/`: the project pages at its root, then `guides/`, `reference/`, `examples/` and
`guidelines/`. Only the README stays at the root of the repository. The README of a module, a client or a
set of scripts stays beside its code.

A page is two files side by side: `name.md` in English and `name.fr.md` in French. Change both in the
same PR. `build` fails when a relative link or an anchor leads
nowhere, or when the two files of a page no longer have the same headings, code blocks, table rows
and links.

The documentation site reads lists more strictly than GitHub, and `build` fails on a list the site
would show differently. Inside a list item, indent a nested list, a code block or a paragraph that
follows an empty line by four spaces per level. Leave an empty line before a list, and before the
item that follows such a block.

```sh
python3 scripts/ci/docs_links.py   # links, anchors, English and French in step
python3 build_public_docs.py       # builds the site, needs mkdocs-material
```

### Replay a simulation

The simulations bring members down and cut the network in a reproducible way. [Nightly](../.github/workflows/nightly.yml)
plays more of them on `main`, with fixed seeds and seeds drawn from the date. Every weekend the full
campaign adds the demos, the JCache TCK, PostgreSQL, the other systems
and the [upgrade checks](../scripts/qualification/upgrade/README.md).
A failure gives its seed and the command that replays it alone, for example

```sh
./gradlew :legio-core:simTest --tests 'io.fginc.legio.sim.MapRetrySimulationTest.xxx' -Dlegio.sim.seed=20261223417
```

`-Dlegio.sim.firstSeed=F -Dlegio.sim.seeds=N` replays a whole range, from F to F + N − 1.
To replay the disk restart and recovery tests, run `python3 -B scripts/ci/recovery.py` on Linux with Java 25.

### Dependencies

`./gradlew dependencyUpdates` looks for the stable versions of all modules. The
[Gradle Versions plugin](https://plugins.gradle.org/plugin/io.github.ben-manes.versions) writes
`build/dependencyUpdates/report.txt` and `build/dependencyUpdates/report.json` and changes no
dependency. To refresh the cached metadata, add `--refresh-dependencies`.

To compare the runtime and test dependencies with the known security advisories, follow the
[local check with OSV](guidelines/osv.md). It includes the transitive versions resolved by Gradle.

The GitHub actions are pinned by SHA. The Gradle wrapper verifies the SHA-256 checksum of its
distribution, and the base image of `legio-server` is named by its digest. Dependabot proposes
updates every week, except for the base image (the command is in a comment in
`legio-server/build.gradle.kts`).

### Community with nothing private

`./gradlew checkCommunity`, run by `check`, rejects a dependency taken from anywhere but a public repository and
a module missing from [Community](COMMUNITY.md#modules). After a change to the build or before a release,
`python3 -B scripts/ci/community.py` redoes the whole proof from an empty directory, then without network.
Allow a few minutes and the disk space of all the dependencies, freed at the end.

### Messages between members

Members talk only to members with the same `ClusterProtocol.NUMBER`. Raise it by one, once per release, as soon as the
release adds or changes a message, a field, a message type or a CP command, even at the end of a message. A release that
keeps the number promises that its members can replace those of the previous one, one at a time: prove it with
`python3 scripts/qualification/upgrade/upgrade.py`.

### Modularity

`./gradlew checkModularity` applies the [common rules](../gradle/modularity.gradle.kts) to every Java
subproject, new ones included. The task is part of `check`, and therefore of `build`.
It analyses the compiled `main` classes with [ArchUnit](https://www.archunit.org/). The other
source sets, including the tests and the benchmarks, are outside this check.

- Only `legio-core` may define or use classes under `io.fginc.legio.internal`.
- On the production compile and runtime paths of `legio-core` and `legio-api`, a single dependency
  is allowed, from `legio-core` to `legio-api`. Transitive artifacts and local dependencies are
  checked as well.
- The [reference list](../gradle/core-surface.txt) records the public types, nested types included,
  of `io.fginc.legio`, `io.fginc.legio.api`, `io.fginc.legio.spi`, `io.fginc.legio.engine` and `io.fginc.legio.api.protocol`.
  It tracks the public methods declared in the last three packages and on `LegioNode`,
  `Legio`, `Services`, `MemberContext` and its nested types, `MemberStructures`, `MemberConsensus`,
  `MapQueries`, `MapQueries.Client`,
  `CpSnapshot.Monitor`, `ServiceMaps`, `TypeChecks`, `ClusterInfo.Renderer`, `JvmInfo.Sampler` and the contracts
  `Option`, `Options`, `ServiceEnvironment` and `StoragePolicy` of `LegioConfig`. The record includes
  the parameters and the return type, with their generic arguments.
- The check also records the top-level types of the packages `io.fginc.legio.engine`,
  `io.fginc.legio.api.protocol` and of the internal layers `collections`, `compute`, `crypto`, `dataset`, `files`,
  `nearcache`, `persistence`, `query`, `raft` and `stream`, as well as the direct uses of the monitored
  HTTP, JDBC and JVM management APIs of the JDK.

An addition or a stale entry makes the check fail. Each module writes its record to
`build/reports/modularity/surface.txt` under its own directory. To look at both records even when
the check fails, run from the repository root

```sh
./gradlew --continue :legio-core:checkModularity :legio-api:checkModularity
cat legio-core/build/reports/modularity/surface.txt legio-api/build/reports/modularity/surface.txt \
  | LC_ALL=C sort | diff -u gradle/core-surface.txt -
```

Remove the deleted entries so that they cannot come back. Before any addition, prefer a separate
module and justify each exception following the [modularity guide](guidelines/modularity.md).
The check never changes the reference. The architecture tests of the core complete this check:
they verify the layers, the cycles and the internal types in signatures, generics included.
See [section 2 of the architecture](ARCHITECTURE.md#2-layers-and-packages).

The [modularity-review](../.github/workflows/modularity-review.yml) check verifies that the five
answers of the [PR template](../.github/pull_request_template.md) are present for changes to
`legio-core` or `legio-api`, tests and documentation included, and for a new module.
Editing the description runs the check again with no need for a commit. The human review
assesses the guarantees, the choice of location and the test results.
After the commit, check a description saved in `pr.md` locally with the following command.

```sh
python3 -B scripts/ci/modularity_review.py --base "$(git merge-base origin/main HEAD)" --body pr.md
```
