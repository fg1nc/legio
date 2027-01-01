<!-- Keep in sync with README.fr.md. -->

# legio-examples

[Français](README.fr.md)

One short, readable demo per key feature of Legio, to show how to use it. Each demo
starts its own nodes, shows a feature, checks what it prints, then stops its nodes.

| I want to… | Page |
| --- | --- |
| run a demo or browse the catalog | [Demos](../docs/examples/demos.md) ([Français](../docs/examples/demos.fr.md)) |
| chat in real time on three nodes | [Rostra](../docs/examples/rostra.md) ([Français](../docs/examples/rostra.fr.md)) |
| call a server without a JVM on the client side | [HTTP clients](../docs/examples/http-clients.md) ([Français](../docs/examples/http-clients.fr.md)) |

```bash
./gradlew demo                      # lists the demos by theme (or ./gradlew :legio-examples:run)
./gradlew demo -Pdemo=redundancy    # runs a demo
```

This module contains the code of the demos, their launcher (`Demos`, command `legio-demo`) and the local
web gallery (`DemoWeb`). The rest of this page is for anyone who adds or changes a demo.

Everything goes through the logger (slf4j, rendered by Logback according to `src/main/resources/legio-examples-logback.xml`): what the demo shows, as plain
lines on standard output (without date or level; a warning or an error keeps its
level); the logs of the nodes, on standard error, warnings only by default.

## Add a demo

Each key feature comes with its demo, in the same pull request:

1. a class in `io.fginc.legio.examples.<domain>` (one package per domain: `map`, `serial`,
   `cluster`, `files`, `crypto`, `security`, `compute`, `workflow`, `structures`, or a new one), modeled on the others: tutorial Javadoc,
   `public static void run(DemoOutput out)`, and a `main` that calls `Demos.main("<name>")`;
2. a line in `Demos.ALL`, next to the demos of the same theme (`DemoTheme`, name, one-line description, `MyClass::run`);
3. a row in the table of this theme in [`docs/examples/demos.fr.md`](../docs/examples/demos.fr.md#catalogue), in the format
   `` | `name` | `package.Class` | what it shows | duration | ``, and its translation in [`demos.md`](../docs/examples/demos.md#catalogue).
   The gallery reads the French table: a demo without a row, or a row without a demo, prevents it from starting.
   Keep the order of `Demos.ALL`: `DemosTest` compares the two;
4. a short French title in `titles` of `src/main/resources/gallery/gallery.js`.

The `DemosTest` test runs each demo of `Demos.ALL`: nothing else to write.

Rules (checked by `ExamplesArchitectureTest` when possible):

- **Public API only**: `io.fginc.legio`, `io.fginc.legio.api` and `io.fginc.legio.spi`, never `io.fginc.legio.internal`.
- **Everything goes through the logger**: what you show goes through `DemoOutput` (`step` for a step,
  `println`, `printf`), which writes to the slf4j logger `io.fginc.legio.examples`; never `System.out`
  or `System.err`, even for the list of demos. The test reads this logger.
- **What you print is checked**: `Expect.that(condition, "what must happen")` where the demo tells
  the reader what to see, so that the test fails if Legio stops doing it.
- **Wait for a condition, never for a fixed time**: `cluster.awaitMembers(…)`,
  `DemoCluster.awaitRedundancy(…)`, `Await.until(…)` (30 s at most); a demo stays fast on a
  free machine and correct on a loaded machine.
- **A few seconds at most** per demo.

Common tools, in `io.fginc.legio.examples`:

| Class | Role |
|---|---|
| `DemoCluster` | The nodes of a demo: `withSlots(n)`, `start(i)`, `start(i, config -> …)` for a setting specific to the node, `startInChildJvm(i)`, `awaitMembers`, `awaitRedundancy`; `close()` stops everything. Failure detection in about 1 s (5 s by default) |
| `ChildNode` | A node in a separate JVM, same classpath: `kill()` kills it like a machine that crashes (`kill -9`), the only way to do it with the public API. It stops by itself if the demo dies |
| `Await`, `Expect` | Wait for a condition, check what you show |
| `DemoOutput` | What the demo shows, through the logger `io.fginc.legio.examples` (a plain line, the level only for a warning or an error) |

## No demo yet

- **Deterministic simulation** (a network partition replayed from a seed): the
  `io.fginc.legio.sim` testkit lives in the test sources of `legio-core` and relies on internal classes;
  it is not published. Its demo will come with the `legio-testkit` module (see ARCHITECTURE.md, §10).
