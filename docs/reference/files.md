[Legio guides](../README.md) / [Reference](../../REFERENCE.md) · [Français](files.fr.md)

<!-- Keep in sync with files.fr.md. -->

# Files

Add [`legio-files`](../../legio-files/README.md) and enable
`LegioConfig.builder().service(LegioFiles.SERVICE).build()` on the members that
open files. The members that store the blocks can limit themselves to the
core and its API. The disk storage configuration applies to the latter.

> **V1 limit.** If all the members stop, the cluster loses the tree and the
> files become inaccessible, even with [blocks on disk](#blocks-on-disk).
> Keep an external copy of the files that you need to recover after a full shutdown.

`LegioFiles.on(legio, "docs")` is a file tree shared by the whole cluster. The content is
split into 4 MiB blocks stored like map entries (so replicated: `LEGIO_BACKUP_COUNT`);
the streams never have more than one block in memory, whatever the size of the file.

```java
LegioFiles docs = LegioFiles.on(legio, "docs");
docs.createDirectories("rapports/2026");
try (OutputStream out = docs.newOutputStream("rapports/2026/q4.pdf")) {
    source.transferTo(out);                         // published when the stream closes
}
docs.write("rapports/2026/q4.pdf", source);         // same, but nothing is published if source fails
try (InputStream in = docs.newInputStream("rapports/2026/q4.pdf")) { ... }
try (SeekableByteChannel ch = docs.newReadChannel("rapports/2026/q4.pdf")) {
    long size = ch.size();                          // size of the opened version, read afterwards
}
docs.list("rapports/2026");                         // [q4.pdf]
docs.move("rapports/2026/q4.pdf", "rapports/q4.pdf");
docs.createDirectories("archives");
docs.move("rapports", "archives/rapports");         // the whole directory, in one go
docs.delete("archives/rapports/q4.pdf");
```

With `java.nio.file`, as long as a node runs in the JVM:

```java
Path pdf = Path.of(URI.create("legio:/docs/rapports/q4.pdf"));
Files.createDirectories(pdf.getParent());
Files.copy(Path.of("/tmp/q4.pdf"), pdf);
Files.size(pdf); Files.list(pdf.getParent()); Files.move(pdf, pdf.resolveSibling("final.pdf"));
Files.move(pdf.getParent(), pdf.getParent().resolveSibling("archives-2026"), StandardCopyOption.ATOMIC_MOVE);
```

`legio:/<arbre>/<chemin>` designates the only cluster that has a file system open in the JVM; with several
clusters, name it: `legio://<cluster>/<arbre>/<chemin>`. `docs.path("q4.pdf")` and
`LegioFiles.fileSystem(legio)` give the same `Path` objects without going through the URI.

- **Atomic write**: a file appears, or replaces its content, all at once, when the stream
  closes. Two writers of the same file both succeed: the last one to close wins.
- **Stable read**: a reader keeps reading the content it opened even if the file is
  replaced or deleted in the meantime. A reader that is idle for more than 2 minutes can lose it.
  `newReadChannel` gives the size and the bytes of that same version: a download thus announces
  its length without risking a rewrite between the two.
- **Atomic move**: `move` (and `Files.move`, `ATOMIC_MOVE` accepted) moves a file or
  a directory with all its content in a single step: the readers see it at the old path
  up to one instant, at the new one afterwards, never at both and never nowhere. No block is copied,
  no entry under the directory is rewritten: a directory of a million files moves
  as fast as an empty one. Between two trees, `Files.move` copies then deletes (a
  file or an empty directory) and refuses `ATOMIC_MOVE`; a non-empty directory is refused there
  (`DirectoryNotEmptyException`) before any write, and the target stays intact.
- **Listing by index**: each directory keeps the list of its children in a map entry;
  `list` and `Files.list` read that entry alone, without walking the tree (100 files
  listed in 0.5 ms in a tree of 100,000 files, against 47 ms when walking all the
  metadata). Resolving a path reads the index of each directory it crosses.
- **Cleanup**: deletions and replacements free the blocks right away. The leftovers of a
  failure (dead writer or reader, interrupted move or deletion) go away with
  `docs.sweep()`, to run from time to time (every hour is enough); an interrupted move
  is also finished or canceled by the first operation that it hinders.
- The parent folder of a file must exist. `APPEND`, writing anywhere but at the end of the file and
  watching (`WatchService`) are not supported. Each creation or deletion rewrites
  the index of its directory: beyond a few tens of thousands of entries in the same
  directory, prefer subdirectories.
- The maps under `__legio.binary:files` are reserved for the catalog and the file trees.
- **Deduplication**: in a tree, a 4 MiB block is stored once whatever the
  number of files, versions or positions that carry it (see
  [Deduplicated blocks](#deduplicated-blocks)).
- By default, the blocks stay in the Java heap of the data nodes. With `LEGIO_FILES_STORE=disk`,
  they go to their disk: see below.
- A tree can be encrypted end to end, paths included:
  `LegioConfig.builder().service(LegioFiles.SERVICE).storagePolicy("coffre", FileTreeConfig.builder().encrypted(true).build())`, see
  [Encryption](security.md#encryption).
## Blocks on disk

The local storage `LEGIO_FILES_STORE=disk` uses [`legio-persistence`](../../legio-persistence/README.md)
on each data member. The `legio-files` module provides the operations on the files.

```java
LegioNode.start(LegioConfig.builder()
        .dataDir(Path.of("/var/lib/legio"))                 // LEGIO_DATA_DIR
        .fileStorage(LegioConfig.FileStorage.DISK)          // LEGIO_FILES_STORE=disk
        .fileStorageMaxBytes(500L << 30)                    // LEGIO_FILES_MAX_BYTES=500g
        .build());
```

Each data node then keeps the blocks of which it holds a copy in
`<data dir>/blocks/<partition>/<id>`, one file per block. The heap keeps only a reference of
37 bytes per block (length and SHA-256): the files of the cluster can exceed its memory
(576 MiB written and read back by a node whose heap is 512 MiB, 8 MiB of heap used afterwards). Same
APIs, same replication, same encryption: a block of an encrypted tree is written sealed.

- **Confirmed write**. With `LEGIO_FILES_SYNC=true`, the node syncs the temporary
  file before its atomic rename. On POSIX, it also syncs the parent of the
  partition directory at the first write, and the directory after each rename.
  A sync error makes the write fail. To replace a block, the POSIX
  volume must accept the hard links that make it possible to restore the old block in case of
  error. The resistance to power cuts depends on whether the volume and the
  hardware honor `fsync`. On Windows, Java syncs only the file, and the persistence of the rename
  after a power cut remains uncertain. With `LEGIO_FILES_SYNC=false`, the node lets the system
  schedule all the writes. See also the [consistency per operation](maps.md#consistency-per-operation).
- **Damaged or lost block**: each file carries a CRC-32C. A block that is truncated, modified or erased is
  detected on read, or by the background scrub (`LEGIO_FILES_SCRUB_RATE`). The node reports it
  (warning), puts the file in `blocks/corrupt/` and forgets it: the read in progress asks
  the other copies for it, and the periodic comparison of the copies copies it back. If no healthy
  copy is left, the read fails with an explicit `FileSystemException`.
- **Disk full** or limit `LEGIO_FILES_MAX_BYTES` reached: the write of the file fails
  (`IOException` “Block store full”) with no retry, nothing is published, the blocks already written
  are deleted and the previous content of the file stays.
  The server API answers 507. One full backup copy is enough to refuse the upload, unless
  `LEGIO_FILES_MIN_COPIES` accepts fewer copies: the block then has one copy less until
  that node has room again (warning
  “Backup copies refused here” in its log, once a minute at most).
- **Deletion**: a block is deleted on all its copies at once; if a copy does not answer,
  the block stays marked for deletion and the next `sweep()` finishes. A move touches no
  block file.
- **Restart**: a node restarted on the same folder with the same identity finds its blocks again
  (read by their headers, without re-reading the data); they count as its copy while it
  catches up with the others, and nothing is rewritten. If it stayed stopped longer than `tombstoneTtl`
  (10 min by default), it throws them away and starts again like a node with no disk: the deletions made
  during its absence could have been forgotten by the other members, and its blocks would come back.
  Only the blocks go: the entries of the node’s [persistent maps](maps.md#persistent-maps)
  stay, including when the whole cluster restarts.
- **Shutdown of the whole cluster.** The names, the directories and the links to the blocks live
  in memory. After a full shutdown, even a brief one, the blocks still present on disk are therefore
  not enough to find the files by their name. `LEGIO_PERSISTENT_MAPS=*` excludes the internal maps
  of the tree. A backup `legio.backupMaps(...)` contains neither this metadata nor the
  blocks of the files.

Measurements on an Apple M4 Pro (demo `files-on-disk`, 2 nodes in one JVM, 64 MiB, one backup
copy): write 156 MiB/s in memory, 76 MiB/s on disk with `fsync`; read on the other
node 723 and 693 MiB/s. A single node with no backup copy: 229 MiB/s for writes and 705 MiB/s for
reads on disk (67 and 313 MiB/s for an encrypted tree).

## Deduplicated blocks

A block is named by the SHA-256 of its bytes: a copy of a file, a new version that
changes only a few blocks, a file that repeats a block store only the new blocks, and a
block already present is not even sent over the network again. Six daily snapshots of 16 MiB in which one
block changes every night (demo `files-dedup`): 9 blocks stored instead of 24 (ratio 2.7), written
twice as fast (208 MiB/s against 98 MiB/s on disk). A block goes away with the last file
that uses it.

```java
LegioConfig.builder()
        .service(LegioFiles.SERVICE)
        .storagePolicy("brut", FileTreeConfig.builder().deduplicated(false).build())   // each block separately
        .storagePolicy("coffre", FileTreeConfig.builder().encrypted(true).deduplicated(true).build());
```

- Active by default for a tree in clear, **inactive by default for an encrypted
  tree**. The blocks are shared only inside a tree, never between two. In
  an encrypted tree, the members see only an HMAC of the name of each block, computed with the
  key of the tree: they can compare it neither to another tree nor to a known
  file. They do see, however, that two blocks of the same tree are equal (one block stored
  instead of two), and a writer of the tree can learn whether a block already exists there by
  watching the storage grow: that is why you have to ask for it.
- Safe against concurrent writers and failures: the last holder that leaves removes the
  generation of the block in the same atomic operation, and a writer that arrives afterwards writes a
  new generation; deleting the old one cannot take the new one with it. What a failure
  leaves (holder without a file, generation to delete) goes away at the next `sweep()`.
- Cost: a few more small operations per block written (holders, “stored” mark,
  manifest), one more per block read (manifest), negligible next to 4 MiB of bytes. A heavily
  shared block keeps the list of its holders in one entry: a few tens of bytes per file
  that carries it.

## Copies of a file

An upload is confirmed only once its blocks and its metadata are written on all the copies that the
data members present allow: `LEGIO_BACKUP_COUNT + 1`, or fewer in a smaller
cluster, down to a single one on a lone node. Otherwise the upload fails with an `IOException`, nothing is published
and the old content stays. Losing a node afterwards therefore loses no confirmed file, as long as
each file had at least two copies.

- **Full backup copy**: immediate refusal, with the reason.
- **Node that goes down during the upload**: the write waits until it is removed from the cluster
  (`suspicionTimeout`, or about one second if its process is killed), then settles for the remaining
  copies; beyond `operationTimeout`, it fails.
- **At least N copies**: `LEGIO_FILES_MIN_COPIES=N` (`.fileMinCopies(N)`) sets a firm number. A
  cluster of fewer than N data members then refuses the uploads. With `1`, an upload goes through even if its
  backup copy fails; it is retried afterwards.
- If a copy is missing at the time of publishing, the new content can be visible for a short moment
  before it is withdrawn.
- A move or a deletion does not wait for the confirmation of all the copies.
- **See what is missing**: `clusterInfo()` counts the blocks without all their copies
  (`blocksAtRisk`) and switches to `AT_RISK` if there are any, even if the partitions are complete; `SAFE`
  comes back when the copies are rebuilt. Same value in `/info`, the consoles and the metric
  `legio_file_blocks_at_risk` (alert on `sum(legio_file_blocks_at_risk) > 0`). A missing copy shows up
  in about 4 seconds. The number is a minimum: each node compares, partition by partition, its
  number of blocks with that of the backup copies, not the blocks one by one.
- Demo: `./gradlew demo -Pdemo=files-copies`.

## Block statistics

```java
FileTreeStats s = LegioFiles.on(legio, "rapports").stats();   // the whole cluster, for one tree
s.fileBlocks();          // 9: block positions of the files (a 10 MiB file has 3)
s.storedBlocks();        // 4: distinct blocks stored (each on backupCount + 1 members)
s.sharedBlocks();        // 3: blocks used by several contents (files or versions)
s.deduplicationRatio();  // 2.25 = fileBlocks / storedBlocks
s.pendingGenerations();  // 0: removed copies not yet erased everywhere (see sweep())

for (MemberInfo m : legio.clusterInfo().get().members()) {     // per member
    m.storage().ifPresent(st -> log.info("{} : {} blocs, {} octets",
            m.member(), st.blocks(), st.blockBytes()));         // primary and backup copies
}
```

- **Per member**: `MemberInfo.Storage.blocks()` and `blockBytes()` count the blocks kept by the
  member’s `BlockStore` (on disk with `LEGIO_FILES_STORE=disk`, in the heap otherwise), primary
  and backup copies, all trees together; they are already included in its entries and
  its bytes. `legio.info()` gives them for the local node, `clusterInfo()` for each member; they
  are also the gauges `legio_file_blocks` and `legio_file_block_bytes` of `/metrics`, and two
  columns of the web console (Cluster). The bytes count data and key (about 70 bytes); on
  disk, each block file adds a header of about a hundred bytes.
- **Per tree**: `files.stats()` reads all the block references of the tree on all
  the members (like a `sweep()`): call it for a report, not on every request. The result is
  a scan, not a snapshot: a write in progress may be counted only in part.
  The web console shows it at the top of each tree (Fichiers, meaning Files), on opening and on
  “Actualiser” (Refresh). Without deduplication (encrypted tree by default), the ratio stays 1.
- `pendingGenerations` is normally 0: a deletion erases its blocks right away on all
  their copies. It grows when a member did not answer an erase; the next `sweep()` takes
  them up again.
- Demo: `./gradlew demo -Pdemo=files-stats`.
