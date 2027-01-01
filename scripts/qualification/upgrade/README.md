<!-- Keep in sync with README.fr.md. -->

# Upgrade from a published version to that of the repository

[Français](README.fr.md)

This run starts real processes in two versions of Legio, on the same disks, and compares what they
return with what the [upgrade page](../../../docs/guides/upgrade.md) promises. It stays outside `./gradlew build`:
it downloads the published version and takes about ten minutes. It needs a JDK 25 in `JAVA_HOME`, Python 3.10
or later and the network the first time. From the repository root:

```sh
python3 scripts/qualification/upgrade/upgrade.py                 # everything
python3 scripts/qualification/upgrade/upgrade.py disk clients    # a part
python3 scripts/qualification/upgrade/upgrade.py --from 0.9.0 --to 0.10.0  # historical run
```

By default, the starting point is the **published 0.10.0**. The target is the code of the repository.
The two versions must stay on distinct protocols. A 0.10.0 member that meets
0.11.0 at startup must stop on an explicit refusal. The test that simulates two groups
already started is in `OtherVersionSimulationTest`.

| Case | Course |
|---|---|
| `disk` | Three members of the old version are killed (`SIGKILL`) with an open CP session and a durable batch in progress. The new version takes over their disks. A copy of the same disks, restarted in the old version, serves as a control |
| `back` | Return to the old version on the same disks, without and then with each kind of new object |
| `mixed` | The two versions meet: a member joins members of the other version, in each direction, then two old members try to join an isolated new member. They must refuse each other without exchanging anything, and those that stay together must lose nothing. The same replacement is done again with `legio-server` |
| `clients` | Java and Python clients of both versions, on `legio-server` members of both versions. A new client on old servers must receive `UnsupportedCapabilityException` without changing anything |

Each run writes `report.md`, the disks and the logs to `build/qualification/upgrade/<date>`. In the last column,
`ok` and `BROKEN` compare a promise with what happened, `-` notes a behavior that nothing promises. The script
ends with an error if it finds a `BROKEN`. `--work` changes the directory and `--from` starts from another published version.

## Continuous integration

Each weekend and on demand in `full` mode, [Nightly](../../../.github/workflows/nightly.yml)
runs all four cases in the `upgrade` job. The `upgrade` artifact contains the report even if a case fails.
The `night` and `simulations` modes skip these checks.

To reuse a run on `main`, [Release](../../../.github/workflows/release.yml) checks that the sources match
apart from the version and that the build, the upgrade checks and all sixteen simulation shards passed
in the same run. Otherwise the tag runs all four cases again before publication.

## Adapt

- [Member.java](Member.java), [Client.java](Client.java) and [Kept.java](Kept.java) use only the API of the old version. They are
  compiled only once, with it: the new version must still run the same classes.
- [Newer.java](Newer.java), [NewerClient.java](NewerClient.java), the submission and removal test `TaskProbe.java` and the `newer` list of [client.py](client.py) call what the
  new version adds. The report names the capabilities that they do not try yet.
