<!-- Keep in sync with README.fr.md. -->

# legio-reports

[Français](README.fr.md)

For an embedded member, add `runtimeOnly("io.fginc.legio:legio-reports:$legioVersion")`.
The module provides the banner, the aligned table of `ClusterInfo.toString()` and the descriptions
of the default serializer. Without it, a member can still read and write. It logs
one line at startup and reports the missing provider in `EntryDescription.error()`
when it has to describe a value. The server and the console already include this module.

The core detects sealed values before rendering. On a member without the keys,
the list shows `(encrypted)` and a protected key stays represented by its HMAC.

The `info` and `apps` commands use the same text and JSON rendering in
[`legio-server`](../legio-server/README.md) and [`legio-console`](../legio-console/README.md).
`Reports.mapNames` prepares the names for completion after filtering by read rights.

`FileDownload` serves the HTTP downloads of both consoles and uses the same channel
to determine the size and to read the data.

`network.js` shows the local view and the placements. On request, `NetworkProbe` calls
`LegioNode.probe` on the selected members and returns the same report to both consoles.
[`flow.js`](../docs/guides/observatory-flux.md) uses the TCP counters and the records
of `LegioNode.keyActivity` to show the tracking of a key in these two interfaces.

`Setting` and `LauncherOptions` define the options of `legio-server` and `legio-console` and their help
(see [Configuration](../docs/reference/configuration.md#configuration)). A new member variable must go into
`Setting.MEMBER`: a test checks it.

This internal module depends on [`legio-core`](../legio-core/README.md), on
[`legio-metrics`](../legio-metrics/README.md), on Picocli and on the `jdk.httpserver` module of the JDK.
The native HTTP client does not embed this module.
