<!-- Keep in sync with README.fr.md. -->

# Legio

[![Build](https://github.com/fg1nc/legio/actions/workflows/build.yml/badge.svg)](https://github.com/fg1nc/legio/actions/workflows/build.yml)
[![Release](https://img.shields.io/github/v/release/fg1nc/legio?include_prereleases&label=release)](https://github.com/fg1nc/legio/releases)
[![License](https://img.shields.io/badge/license-Apache%202.0-blue.svg)](LICENSE)
[![Docs](https://img.shields.io/badge/docs-docs.getlegio.dev-blue.svg)](https://docs.getlegio.dev/)

**A distributed data and compute grid for the JVM.** Legio spreads the entries of a map across
several servers, keeps backup copies on other members and runs your computations next to the data.
The core runs on a JDK 25 with no external dependency.

**[Read the documentation →](https://docs.getlegio.dev/)** · [Français](README.fr.md) · [Examples](docs/examples/demos.md) · [Roadmap](docs/ROADMAP.md)

![Legio Observatory, the web console served by every server](docs/images/observatory-clair.jpg)

> **Public beta 0.10.0.** APIs and formats can still change. The interface of Observatory, the web console, is in French for now.

## Get started

Already running Legio? To [upgrade from 0.10.0 to 0.11.0](docs/guides/upgrade.md),
back up your data and plan to stop the entire cluster.

You need Docker. Two servers start on your machine, and each one serves the HTTP API and the web console.

**1. Start a cluster**

```sh
curl -fsSLO https://raw.githubusercontent.com/fg1nc/legio/main/docker/quickstart.yaml
docker compose -f quickstart.yaml up -d --wait
```

**2. Write through one server, read through the other**

```sh
curl -X PUT --data world http://localhost:8080/maps/greetings/hello
curl http://localhost:8081/maps/greetings/hello
```

The second command prints `world`.

**3. Watch the cluster**

Open <http://localhost:8080/>. **Legio Observatory** lists both servers under **Membres**
and shows the key `hello` under **Données → Maps → greetings**.

**4. Stop a server**

```sh
docker compose -f quickstart.yaml stop server-1
curl http://localhost:8081/maps/greetings/hello
```

The value is still `world`: the other server held a copy. When you are done, run
`docker compose -f quickstart.yaml down`.

<details>
<summary>Without Docker</summary>

Download and unpack [legio-server and legio-console 0.10.0](https://github.com/fg1nc/legio/releases/tag/v0.10.0).
Java is included. Put the [launchers for your system](docs/REFERENCE.md#packages-with-java-included)
in your `PATH` or call them by their full path.

Run each command in its own terminal. Wait until the first server is ready before you start the other two.

```sh
legio-server --port=5701 --http-port=8080 --seeds=127.0.0.1:5701,127.0.0.1:5702
legio-server --port=5702 --http-port=8081 --seeds=127.0.0.1:5701,127.0.0.1:5702
legio-console --ui --seeds=127.0.0.1:5701,127.0.0.1:5702
```

The console opens your browser and prints the link in its terminal. The `curl` commands
of step 2 work as they are, and `get greetings hello` in the console terminal prints `world` too.

</details>

## Getting started with Java

With a JDK 25, run these commands from the repository root. Each demo starts two local members in the same JVM and closes them when it finishes. You can try both without Docker.

### Map · Share an order

```bash
./gradlew demo -Pdemo=map
```

One member writes order `A-42` and the other reads it from the `orders` map. When the second member ships the order, the first reads `SHIPPED`. Both members then increment four counters for a total of 400.

[Write your first Java map](docs/guides/getting-started-map.md)

### Compute · Estimate π with Monte Carlo

```bash
./gradlew demo -Pdemo=batch-monte-carlo
```

Two members test a million points in the unit square. With seed `2026`, 784,953 satisfy `x² + y² ≤ 1`. The quarter circle covers a fraction π/4 of the square, so **π ≈ 4 × 784,953 / 1,000,000 = 3.139812**. The demo checks the count against a sequential run.

[Write the distributed computation in Java](docs/guides/getting-started-compute.md)

## Use Legio from Java

To query published maps from DBeaver or Java, try the [JDBC driver](legio-jdbc/README.md)
under development for 0.11.0. It requires the [optional JDBC service](legio-jdbc-server/README.md).
The server can also authorize writes by primary key on managed tables.

The 0.10.0 release offers two ways to reach the cluster.

| Use | Entry point | Java | Dependency |
| --- | --- | --- | --- |
| Join the cluster as a member | [`LegioNode.start()`](legio-core/README.md) | 25+ | `io.fginc.legio:legio` |
| Call a server over HTTP without joining | [`Nuntius.connect(uri, token)`](legio-nuntius/README.md) | 17+ | `io.fginc.legio:legio-nuntius` |

With the quickstart cluster running, the HTTP client needs a JDK 17 or later and three files in an
empty folder. Version 0.10.0 comes from the
[public Maven repository](https://maven.getlegio.dev/io/fginc/legio/legio-nuntius/maven-metadata.xml), with no GitHub token.

`build.gradle.kts`

```kotlin
plugins { application }
repositories { maven { url = uri("https://maven.getlegio.dev") } }
dependencies { implementation("io.fginc.legio:legio-nuntius:0.10.0") }
application { mainClass.set("Demo") }
```

`src/main/java/Demo.java`

```java
import io.fginc.legio.nuntius.Nuntius;
import java.net.URI;

public class Demo {
    public static void main(String[] args) {
        try (var first = Nuntius.connect(URI.create("http://127.0.0.1:8080"));
             var second = Nuntius.connect(URI.create("http://127.0.0.1:8081"))) {
            first.map("greetings").put("hello", "world");
            System.out.println(second.map("greetings").get("hello"));
        }
    }
}
```

Run `gradle run`. The program prints `world`.

<details>
<summary>With Maven 3.9.9 or later</summary>

`pom.xml`

```xml
<project xmlns="http://maven.apache.org/POM/4.0.0">
  <modelVersion>4.0.0</modelVersion>
  <groupId>demo</groupId>
  <artifactId>demo-legio</artifactId>
  <version>1.0</version>
  <properties>
    <maven.compiler.release>17</maven.compiler.release>
  </properties>
  <repositories>
    <repository>
      <id>legio</id>
      <url>https://maven.getlegio.dev</url>
    </repository>
  </repositories>
  <dependencies>
    <dependency>
      <groupId>io.fginc.legio</groupId>
      <artifactId>legio-nuntius</artifactId>
      <version>0.10.0</version>
    </dependency>
  </dependencies>
</project>
```

Run `mvn compile exec:java -Dexec.mainClass=Demo`.

</details>

<a id="dépendance-gradle-et-publication"></a>

[Other Maven repositories and publishing](docs/REFERENCE.md#gradle-dependency-and-publishing)

## What you get

- **Replicated maps.** 271 partitions, one backup copy by default, placement aware of hosts, racks and zones, optional persistence.
- **No special node.** Members probe each other. When one dies, a backup copy takes over and a new copy is made.
- **Compute next to the data.** Tasks, batches and Datasets, SQL queries, and connectors for CSV, Parquet and JDBC.
- **Streaming.** Streams that run on the cluster, with a Kafka connector.
- **Security.** Cluster secret, TLS between members, approved nodes, client-side AES-256-GCM encryption.
- **Operations.** Observatory, a command line, a Helm chart, and metrics, logs and traces in Grafana.
- **Your stack.** Spring Boot starter, JCache, a Python client and HTTP examples in six languages.

## Where to go next

| I want to… | Read |
| --- | --- |
| go through the first cluster step by step | [Getting started](docs/guides/getting-started.md) |
| follow the guides | [docs.getlegio.dev](https://docs.getlegio.dev/) or the [guide index](docs/README.md) |
| run the demos | [Examples](docs/examples/demos.md) |
| pick the modules my application needs | [Modules](docs/guides/modules.md) |
| distribute a computation | [Compute and streaming](docs/guides/compute.md) |
| deploy on Kubernetes | [Kubernetes](docs/guides/kubernetes.md) and the [Helm chart](charts/legio/README.md) |
| look up an option or a command | [Reference](docs/REFERENCE.md) |
| understand the design | [Architecture](docs/ARCHITECTURE.md) |
| see what changed and what comes next | [Changelog](docs/CHANGELOG.md) and [Roadmap](docs/ROADMAP.md) |
| know what is free and what is paid | [Legio Community](docs/COMMUNITY.md) |
| build from source and contribute | [Contributing](docs/CONTRIBUTING.md) |
| report a security problem | [Security policy](docs/SECURITY.md) |

Legio is released under the [Apache 2.0 licence](LICENSE). Most of it is written with AI agents:
[how, and what you can check](docs/CONTRIBUTING.md#how-legio-is-written).
