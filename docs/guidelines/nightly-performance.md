<!-- Keep in sync with nightly-performance.fr.md. -->

# Detect a slowdown every night

[Français](nightly-performance.fr.md)

One command says whether the `main` branch became slower than the last published version. It measures
both in the same run, in turn, on the machine where you start it. It keeps no reference figure: what
slows the machine down that night slows both versions down.

No workflow starts it. The machines of GitHub Actions are shared and too irregular, and a machine of
ours must not be attached to a public repository. Start it from the scheduler of a quiet machine.

## Start the command

With git, Python 3.9 or later, a JDK 25, and 8 GB of free memory, on macOS or Linux:

```sh
python3 scripts/performance/nightly.py          # the last v* tag and origin/main: about 30 minutes, 85 at most
python3 scripts/performance/nightly.py --quick  # shows that everything works, in 10 minutes; figures mean nothing
```

| Option | Effect | Default |
|---|---|---|
| `--results` | Folder that receives one dated folder per run, outside the repository | `~/.local/state/legio-performance` |
| `--base` | Revision to compare with | the last `v*` tag before the candidate, release candidates included |
| `--candidate` | Revision to judge | `origin/main`, fetched first |
| `--cases` | Some of the cases, separated by commas | all |
| `--rounds` | Runs of each side | 6 |
| `--least` | Calm runs of each side needed to decide | 5 |
| `--tolerance` | Smallest difference that counts, in percent | 10 |
| `--quiet` | Processors that the other programs may use | 2 |
| `--wait` | Longest wait for a quiet machine before a run, in minutes | 15 |
| `--limit` | Limit of the whole command, in minutes | 85 |
| `--force` | Measure even when both revisions already were | |

The command builds both revisions from source in a temporary folder of `--results`, which it removes.
It never changes your checkout. Set `GRADLE_USER_HOME` to give it caches of its own.

## Read the result

| Exit code | Meaning |
|---|---|
| 0 | No regression. Also when `main` has not moved since the last decision |
| 10 | At least one case is slower |
| 20 | Not measured, or not well enough to tell: busy machine, time limit, build failure, another run in progress |
| other | The command itself failed |

`summary.md`, in the dated folder, gives the median, the lowest and the highest time of each case on
each side. The results of JMH and the logs are next to it. Nothing leaves the machine.

| Decision | Condition |
|---|---|
| slower, faster | Every round of one side is beyond every round of the other, and the medians differ by more than the tolerance |
| no difference | The medians differ by less than the tolerance |
| no decision | The medians differ by more, but the rounds overlap; or too few calm rounds |
| not compared | The published version does not have this case |

With six rounds on each side, chance alone gives a false “slower” in at most one case out of 924 when
the two versions are identical and the rounds independent: with five cases, about one night out of 185.
The tolerance makes it rarer. A disturbance that lasts makes it more frequent: before looking for the
cause of a regression, confirm it with `--force`.

## What is measured

Three members in one JVM, on the loopback. The map has 400,000 entries of 100 bytes, one backup, and
more than 10,000 entries per partition.

| Case | Time measured |
|---|---|
| `get`, `set` | One read or one write, one caller |
| `scan` | Reading the whole map, page by page |
| `compareCopies` | One round of comparison of the copies on the three members, after 1,000 writes |
| `purge` | From the expiry of every entry until the members hold none |

- A slowdown below the tolerance is not seen, nor one that only takes back a
  gain made since the last version.
- `purge` follows the pace of the background task more than its processor cost.
- The cases say nothing about a real network, disk persistence or many callers at once.

## Add a case

Add a method to [Nightly.java](../../legio-bench/src/jmh/java/io/fginc/legio/bench/Nightly.java), and its
name to `CASES` in [nightly.py](../../scripts/performance/nightly.py). This file, taken from the checkout
that holds the command, is compiled against both revisions: use only the public API that both have. Reach
the rest by reflection while preparing the case. It then fails alone on the revision that lacks it, and
the other cases are still compared. When the file does not compile on one side, the command says so and
exits with 20.

## Schedule it

Use a clone that serves only this purpose, so that the command follows `main`. With cron:

```text
30 3 * * * cd /path/to/legio && git pull -q --ff-only && python3 scripts/performance/nightly.py >> /path/to/nightly.log 2>&1
```

On macOS, with launchd: `ProcessType` avoids the processors kept for background tasks.

```xml
<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0">
<dict>
  <key>Label</key><string>org.example.legio-performance</string>
  <key>ProgramArguments</key>
  <array>
    <string>/bin/sh</string>
    <string>-c</string>
    <string>git pull -q --ff-only &amp;&amp; exec python3 scripts/performance/nightly.py</string>
  </array>
  <key>WorkingDirectory</key><string>/path/to/legio</string>
  <key>EnvironmentVariables</key>
  <dict>
    <key>JAVA_HOME</key><string>/path/to/jdk-25</string>
  </dict>
  <key>StartCalendarInterval</key>
  <dict><key>Hour</key><integer>3</integer><key>Minute</key><integer>30</integer></dict>
  <key>ProcessType</key><string>Interactive</string>
  <key>StandardOutPath</key><string>/path/to/nightly.log</string>
  <key>StandardErrorPath</key><string>/path/to/nightly.log</string>
</dict>
</plist>
```
