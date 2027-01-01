[Legio guides](../README.md) · [Français](doctor.fr.md)

<!-- Keep in sync with doctor.fr.md. -->

# Diagnose a member with Observatory

In **Accueil** (Home), click **Diagnostic** (Diagnosis). Note the name of the observer: the problems
shown are the ones it sees. The `doctor` report remains
a dated snapshot of the observer’s view.

- With `legio-console --ui`, click **Lancer les contrôles** (Run the checks). The console runs
  `doctor --json` on its own member with a collection budget of five seconds.
  Closing the window does not trigger a new collection.
- On the page of a server, copy the command shown and run it in a terminal
  after you have checked the HTTP address. This page stays read-only. To check
  another server, use its explicit HTTP address. The port shown in
  **Membres** (Members) is not enough to determine it.

```sh
legio --server https://noeud.example.org doctor --json
```

If the server is protected, use an operator token through `LEGIO_TOKEN_FILE`.
The browser passes no console token to the other members.

| Check | Scope | Where to go next |
|---|---|---|
| Réseau (Network) | Availability and suspects seen by the observer | [Discovery and links](operations.md) |
| Copies | Partitions and file blocks of the cluster | [Redundancy](data.md) |
| Stockage (Storage) | Persistence and losses seen locally | [Volume recovery](persistence.md) |
| Mémoire hors tas (Off-heap memory) | Members of the cluster with a limit reached at 90% or more | Compare the `storage.offHeap` counters in `info --json` |
| Configuration | Quorums and placement seen by the observer | [Quorums](../reference/cluster.md#split-brain-protection) and topology of the members |

A diagnosis shown as **Sain** (healthy) covers only these checks at the time of the sample.
If the result is **Dégradé** (degraded), follow the link of the failing check.
If the report is **Incomplet** (incomplete), treat the unavailable checks as unknown,
check the rights, the API version and the responses of the members, then run
the collection again. The other results can still be read. No check starts
a repair or maintenance.

The links of the window open the embedded guide, available offline.
See also [the command and its exit codes](../../legio-cli/README.md#diagnostics-with-doctor).
