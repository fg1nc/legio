<!-- Keep in sync with README.fr.md. -->

# Shared files

[Français](README.fr.md)

Import `io.fginc.legio.files.api.*` to use the local facade. See the [dependencies by role](../docs/reference/member-capabilities.md#facades-and-contracts).

Add `legio-files` at runtime on the members that open files. They can be lite members and hold no partition. Select the service before you start the member.

```java
var config = LegioConfig.builder()
        .service(LegioFiles.SERVICE)
        .build();
try (var node = LegioNode.start(config)) {
    var report = LegioFiles.on(node, "docs").path("report.txt");
    Files.writeString(report, "Today's report");
    System.out.println(Files.readString(LegioFiles.fileSystem(node).getPath("/docs/report.txt")));
}
```

The module provides the NIO scheme `legio:` on the classpath and the module path. Only the members that select the service attach their file system to it. `Path.of(URI.create("legio:/docs/report.txt"))` works when a single cluster is attached. Otherwise give the cluster, for example `legio://production/docs/report.txt`. When the member stops, it detaches its file system.

The storage members need only `legio-core` and `legio-api`. The module writes immutable blocks of 4 MiB at most to the reserved maps `__legio.binary:files/<tree>/@blocks`. The catalog stays at the root `__legio.binary:files`. The `@blocks` marker tells which storage to use, even when no Files engine is running. Writes confirm the available copies before they publish the file. Partition transfers carry the entries, blocks included, without running the file engine.

Each block read checks the length and the SHA-256 recorded in the manifest. If the primary copy is absent or unreadable, the read queries the other copies. If no valid copy answers, the read fails with an `IOException`. Readers hold a lease on the open version. `LegioFiles.on(node, "docs").sweep()` collects the leftovers of interrupted writes and frees the versions that are no longer needed.

`:legio-files:test` checks the NIO activation and detachment. `:legio-core:simTest --tests '*SimulatedFilesRolesTest'` replaces the two storage members after the loss of the only client, rereads the bytes from another lite member and simulates a block that is corrupted and then missing.
