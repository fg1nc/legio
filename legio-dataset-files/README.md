<!-- Keep in sync with README.fr.md. -->

# legio-dataset-files

[Français](README.fr.md)

What the file connectors of datasets, [CSV](../legio-dataset-csv/README.md) and
[Parquet](../legio-dataset-parquet/README.md), share: finding the files of a location, and writing one file per
partition, only once, even if the whole write is run again (`PartFiles`). The module has no dependency and knows no format.

During a write, the directory contains hidden files, deleted at the end:

| File | Role |
|---|---|
| `.write.<id><extension>.<partitions>` | The write `<id>` is announced here. A new run with another number of partitions is refused. |
| `.part-0000N<extension>.<id>` | The partition is written, not visible yet. With `.<uuid>.tmp` added, an attempt is in progress. |
| `.committing.<id>.<uuid>` | A run wants the directory and checks that it is alone there. It removes this file if another write is there. |
| `.commit.<id>` | The write has taken the directory and shows its files. A new run continues the renames. |
| `.overwrites.<id>.<uuid>` | The names of the files and marks that the write will be able to replace, one per line: those seen when it was announced. |
| `.earlier.<uuid>` | The `_SUCCESS` of a write that is being replaced. |
| `.gone.<uuid>` | A file of the replaced write, about to be deleted. |

With replacement, the files of the previous write stay visible until all the partitions are
written. The commit then sets `_SUCCESS` aside, deletes these files, then shows the new ones. In between, the
directory shows part of a single write, without `_SUCCESS`.

`_SUCCESS` ends the write. Each line names a write, the most recent first: `<id> <partitions> <extension>
written`, or `replaced` if another one finished before it in this directory.

It comes with these connectors. It is not an API for applications: the JPMS module `io.fginc.legio.dataset.files`
exports its package only to them.
