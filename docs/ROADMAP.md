<!-- Keep in sync with ROADMAP.fr.md. -->

# Legio roadmap

[Français](ROADMAP.fr.md)

[Version 0.10.0](CHANGELOG.md#0100) is the second public beta.
The [changelog](CHANGELOG.md) describes the features delivered.
The [0.10.0 milestone](https://github.com/fg1nc/legio/milestone/2) groups its work.

## Next versions

The numbers show the order we have in mind. The scope and the dates can change.
Each version links to its GitHub milestone, where the issues show the progress.

| Version | Goal |
| --- | --- |
| [0.11.0](https://github.com/fg1nc/legio/milestone/3) | Process map changes continuously, resume a stream from a savepoint, describe a workflow in a [YAML file](https://github.com/fg1nc/legio/issues/241), consult the history of workflows and [read and write over JDBC](https://github.com/fg1nc/legio/issues/248). |
| [0.12.0](https://github.com/fg1nc/legio/milestone/4) | Back up the maps without interrupting writes and restore file trees. |
| [0.13.0](https://github.com/fg1nc/legio/milestone/5) | Explain SQL plans and process datasets that exceed the memory of one member. |
| [0.14.0](https://github.com/fg1nc/legio/milestone/6) | Sign users in with OIDC, manage key rotation and sign the artifacts. |
| [0.15.0](https://github.com/fg1nc/legio/milestone/7) | Orchestrate Kubernetes upgrades and use Java results in Python and Jupyter. |
| [0.16.0](https://github.com/fg1nc/legio/milestone/8) | Add quotas, composite indexes, adaptive compression and atomic operations by affinity to the maps. |

## JDBC and continuous processing

[0.11.0](https://github.com/fg1nc/legio/issues/248) introduces the [Java 17 JDBC driver](../legio-jdbc/README.md).
Existing maps, published or discovered, stay read-only. [Managed tables](../legio-jdbc-server/README.md)
accept writes by key and batches when the server allows them.
[SQL plans and views](https://github.com/fg1nc/legio/issues/19) are still planned for 0.13.0.

[Change tracking](https://github.com/fg1nc/legio/issues/3) connects tables and maps to streams.
The [JDBC and CDC bench](guides/jdbc-cdc-bench.md) measures the writes and checks the recovery after the loss
of the member in charge of the capture. The console lets you [diagnose the lag](../legio-server/README.md#continuous-streams-and-cdc-lag).

## Workflows

Since 0.10.0, a [Java workflow](guides/workflows.md) can chain Batch,
Dataset and export steps, then resume after a failure. 0.11.0 aims at
[run tracking](https://github.com/fg1nc/legio/issues/14) in the console and through the API.
An operator will be able to compare two runs and review an incident without rerunning the computation.
An interrupted reader will have to be able to resume the collection within the local retention window.

The rest of the [Workflow program](https://github.com/fg1nc/legio/issues/2) has no target version yet.
After the YAML file of 0.11.0 come the
[SQL steps](https://github.com/fg1nc/legio/issues/242), then
[the editor](https://github.com/fg1nc/legio/issues/243).
[Scheduling](https://github.com/fg1nc/legio/issues/244) can progress in parallel, starting with Java workflows.
On a single cluster, [alerts and webhooks](https://github.com/fg1nc/legio/issues/31) will report
a failure or a crossed threshold. [Local diagnostics](https://github.com/fg1nc/legio/issues/54)
will complete the tracking pages with performance profiles.

## Extensions under study

The [extension tracking issue](https://github.com/fg1nc/legio/issues/9) groups the ideas
to evaluate separately before they enter the delivery program.

| Indicative milestone | Study |
| --- | --- |
| [1.2.0](https://github.com/fg1nc/legio/milestone/9) | Optional collections, Bloom filters and time series. |
| [1.3.0](https://github.com/fg1nc/legio/milestone/10) | Analytical exchanges with Arrow, Iceberg and Delta Lake. |
| [1.4.0](https://github.com/fg1nc/legio/milestone/11) | .NET, TypeScript and Go clients, Terraform integration. |
| [1.5.0](https://github.com/fg1nc/legio/milestone/12) | FUSE mount and storage with erasure coding. |
| [1.6.0](https://github.com/fg1nc/legio/milestone/13) | Study of a limited RESP adapter. |
