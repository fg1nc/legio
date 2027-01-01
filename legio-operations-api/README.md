<!-- Keep in sync with README.fr.md. -->

# Portable views of the services · Java 17

[Français](README.fr.md)

Add `io.fginc.legio:legio-operations-api` in the version of the cluster and, with JPMS,
`requires io.fginc.legio.operations;`. The module depends only on [legio-api](../legio-api/README.md)
and the JDK. [Nuntius](../legio-nuntius/README.md) brings it transitively.

```java
import io.fginc.legio.api.Legio;
import io.fginc.legio.operations.BatchOperations;
import io.fginc.legio.operations.FileAccess;
import io.fginc.legio.operations.StreamingOperations;

class Rapport {
    static long compter(Legio client) throws Exception {
        return BatchOperations.on(client).count("prix", BatchOperations.Action.COUNT).count();
    }
}
```

- [`DurableTasks.on(client)`](../docs/reference/compute.md#durable-tasks) submits a task and finds its state and its result again from another client.
- `BatchOperations.on(client)` starts counts, reads the steps and the published results, or requests a cancellation.
- `StreamingOperations.on(client)` connects two text topics and follows or cancels a stream.
- `FileAccess.on(client).files("docs")` opens a file tree. `fileTrees()` lists the file trees on the `FileAccess` view.

These calls use the engine of the chosen member. With Nuntius, the server checks
the rights and the availability of the engine on each request. The module also contains
the report contracts and the formats exchanged between the launchers and the server.
[Rendering](../legio-render/README.md) stays an optional runtime dependency and requires Java 21.

To build a Java plan on a lite member, use the
[submission clients](../docs/reference/member-capabilities.md#remote-submission).
