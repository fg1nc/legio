[Legio guides](../README.md) / [Reference](../REFERENCE.md) · [Français](streaming.fr.md)

<!-- Keep in sync with streaming.fr.md. -->

# Streaming

From a cluster member, [`legio-stream-client`](../../legio-stream-client/README.md)
lets you start and track a stream with `StreamClient.connect(node)`.

Add [`legio-stream`](../../legio-stream/README.md) and enable
`LegioConfig.builder().service(Streams.SERVICE).build()` on the members that
coordinate or run streams. Only the participants in a stream take checkpoints.
A stream can process a local file without Dataset or Files. For a `legio:`
URI, also enable [Files](files.md#files) on the executors concerned.
Each participant receives the full plan. So it must have all the
connectors of the stream, even if its subtask reads only one source.

A stream reads an endless source and transforms it continuously, on the cluster members, without a
driver: `Streams.on(legio).from(source, watermarks)`, transformations, sinks, then
`start(nom)`, which returns a `StreamJob`.

```java
StreamJob job = Streams.on(legio)
        .from(clics, WatermarkStrategy.<Click>eventTime(Click::time, Duration.ofSeconds(5))
                .withIdleTimeout(Duration.ofMinutes(1)))
        .filter(clic -> !clic.robot())
        .keyBy(Click::page)                                     // exchange by hash of the key
        .window(Windows.tumbling(Duration.ofMinutes(1)))        // or sliding(...), session(...)
        .allowedLateness(Duration.ofSeconds(30))
        .lateTo(retardataires)                                  // otherwise dropped and counted
        .aggregate(StreamAggregator.count())
        .to(parMinute)
        .start("clics-par-page");
job.status();                                                   // RUNNING, RESTARTING, FINISHED...
job.cancel();
```

- **Operators and subtasks.** A stream is cut into operators at each `keyBy`. Operator 0
  reads the splits of the source and chains in the same subtask the `map`, `filter`, `flatMap` and
  `to` that follow; each following operator receives the elements according to the hash of their key. The
  parallelism (subtasks per keyed operator) defaults to the number of Streaming executors,
  or `start(nom, parallélisme)`; the source has one subtask per split, at most this parallelism.
  A source subtask preferably runs on a member that its splits prefer
  (`Split.preferredMembers`).
- **Backpressure.** Elements go from one subtask to the next in batches of 32 KiB at most,
  and a batch leaves only with a credit from the receiver (8 batches ahead per channel): a slow
  subtask slows its sources down instead of filling the memory (`StreamStats.backpressureMs`).
- **Event time.** `WatermarkStrategy.eventTime(extracteur, désordre)` timestamps each element;
  the watermark of a split is the largest time read minus the allowed disorder, that of a subtask
  the smallest of its inputs. A split or an input that has been silent for `withIdleTimeout` is
  ignored. `WatermarkStrategy.none()`: processing time.
- **Windows.** Tumbling, sliding and session windows, in event time or processing time
  (`onProcessingTime()`), by `reduce` or `aggregate` (`StreamAggregator`); result
  `WindowResult(clé, début, fin, valeur)`. An element that arrives after the watermark has passed its
  window is late: with `allowedLateness`, the window is kept and fires again; beyond that,
  it goes to the sink of `lateTo` or is dropped, and counted (`StreamStats.lateElements`).
- **Keyed state.** `process(KeyedProcessFunction)`: named values per key (`ctx.state("n")`) and
  timers (`registerTimer`) on the watermark or the clock.
- **No driver.** The job state is in the reserved map `__legio.service:stream/jobs` (a few KiB, a
  lease renewed every second by compare-and-set). If the coordinator leaves, another Streaming
  executor takes over the job. If a subtask fails or its member leaves, the job is redeployed
  (new generation) from its last complete checkpoint. If the application code fails more than
  5 times in a row (with no stable minute between two failures), the job goes to `FAILED`.
- **Without checkpoints (the default).** A restarted job reads its sources again from their beginning, and the
  sinks make what they write visible about every second (`prepare` then `commit`):
  each element is written at least once.
- **Lost messages.** Batches, credits and reports between two members are sent again until
  they are answered (every 200 ms, as long as the receiver is in the view); the receiver ignores a
  duplicate, and a credit carries the number of batches processed since the beginning. A short network cut
  therefore delays the job without freezing it. A batch that cannot leave (an element larger than
  `maxMessageBytes`) makes the subtask fail with this reason: the job restarts, then goes to
  `FAILED` with this error.
- `streams.jobs()` lists the jobs of the cluster from any member; `localStats()` counts
  what the subtasks of this member did. Demo: `./gradlew demo -Pdemo=stream-windows`.

## Following a map or JDBC table

With [`MapChangeSource`](../../legio-stream-client/README.md#follow-the-changes-of-a-map), each partition
supplies a snapshot followed by changes. Register candidates with `autoCapture` on data members
for automatic failover. On `RESET`, discard the previous image of that partition and wait for
`READY` before exposing the new one as complete. Intermediate changes can be lost during an outage.
After the loss of every copy of a partition's log, named subscribers, running jobs and positions
restored from a savepoint all resume with the `RESET` of the next image.

The [console](../../legio-server/README.md#continuous-streams-and-cdc-lag) tracks named subscriber lag.
Stream jobs keep separate positions in their checkpoints. To change parallelism, see the
[savepoint guide](../../legio-stream/README.md#resume-a-stream-from-a-savepoint).

## Exactly once: checkpoints

With `StreamOptions.CHECKPOINT_INTERVAL` (or `LEGIO_STREAM_CHECKPOINT_INTERVAL_MS`; timeout:
`LEGIO_STREAM_CHECKPOINT_TIMEOUT_MS`), the cluster takes
consistent snapshots of each stream, and an element reaches a transactional sink exactly once,
even if members die. The setting is that of the member that **submits** the job: it is kept
in the job state, and all members follow it, whatever their own. An embedded application
with the default configuration therefore starts a job without checkpoints, even on a cluster set
otherwise; `job.awaitCheckpoint` says so with an `IllegalStateException`.

```java
LegioNode legio = LegioNode.start(LegioConfig.builder()
        .service(Streams.SERVICE)
        .option(StreamOptions.CHECKPOINT_INTERVAL, Duration.ofSeconds(5))   // 0 (default): no checkpoints
        .option(StreamOptions.CHECKPOINT_TIMEOUT, Duration.ofMinutes(1))    // beyond that, a checkpoint is abandoned
        .build());
StreamJob job = Streams.on(legio).from(source, WatermarkStrategy.none()) /* ... */ .to(sink).start("commandes");
job.awaitCheckpoint(1, Duration.ofSeconds(30));             // waits for the first complete checkpoint
```

- **Barriers.** Every `interval`, the member that coordinates the job triggers the next
  checkpoint: each source injects its barrier between two reads and records the position of its
  readers; each subtask aligns its inputs, then hands its state (windows, keyed states,
  transactions prepared by its sinks) to the cluster. The numbers are the same for all the
  sources of a job and never come back, even after a takeover by another member.
- **Complete.** A checkpoint is complete when all the subtasks of the job have acknowledged it. Then
  the sinks make visible what they had prepared (`commit`), the sources say so outside
  (`Reader.committed`, for example the Kafka offsets), and the states of the older checkpoints are
  deleted. A checkpoint that is incomplete after `StreamOptions.CHECKPOINT_TIMEOUT`, or in progress when the job
  restarts, is abandoned; one checkpoint at a time.
- **Cleanup during recovery.** If a more recent checkpoint replaces the one that a
  subtask is reading and a chunk has already been deleted, it starts reading again at the beginning of the
  new checkpoint. If the state of the last complete checkpoint cannot be found, the recovery
  fails explicitly to avoid restarting with an empty state.
- **Recovery.** When a member dies or a subtask fails, the job restarts from the last complete
  checkpoint: each reader reopens at its position, each operator gets its state back, each sink
  commits again what the checkpoint had prepared (`commit` must be idempotent); what
  had been prepared after it is never committed, and the corresponding elements are read again. The
  windows resume with the watermark of the checkpoint: an element that was late before the failure is
  still late after it, and a window that already fired does not fire a second time. At restart, each sink
  deletes what its dead writers had prepared for a checkpoint that never completed
  (`Writer.recover`, for example the `.pending` files of `FileStreamSink`).
- **End of a bounded stream.** A subtask whose splits (or inputs) are all finished
  commits nothing by itself: what its sinks wrote last is prepared at the next checkpoint
  and committed when it is complete, like the rest. The job goes to `FINISHED` once each
  subtask has seen this final checkpoint complete: a bounded job therefore finishes at most one checkpoint
  interval (plus the time of the checkpoint) after its last read, and a failure before that reads
  the end again from the last complete checkpoint without committing anything twice.
- **What it costs.** Each checkpoint writes the state of each subtask once in the reserved
  map `__legio.service:stream/snapshots` (chunks of 256 KiB, with the backup copies of the
  cluster, eight chunks written at a time): at most two checkpoints kept (the last complete one,
  the one in progress), that is about `2 × (1 + backups) ×` the total state of the job. A short interval makes
  the writes of the sinks visible sooner, at the price of writing the whole state each time.
  The state of a subtask is serialized on its own thread when the barrier passes, and its chunks
  are written meanwhile: the state never goes in one array and has no maximum size. The
  subtask stops for the time it takes to serialize it (on the order of a second per GB). Chunks
  that the map has not taken yet wait in memory, up to an eighth of the heap per subtask (64 MiB
  at least); beyond, the subtask also waits for the map. A chunk that cannot be written, or a member that dies meanwhile, leaves the
  last complete checkpoint in use.
- **Cancellation.** When a job ends, each subtask publishes the output of the last known complete
  checkpoint (`commit`). It discards the rest (`abort`) only if the decision is final and publication
  succeeded. If publication fails or the member cannot confirm the last checkpoint, some `.pending`
  files may remain. Check the log and the files already published before reusing the same prefix.
  Shutdown does not retry publication.
- **Network partition.** Without CP voters, each side can believe the other is gone and
  redeploy the job. Two generations can then write to the destination.
  To protect the validation of checkpoints, configure the same [CP voters](cluster.md#cp-mode-raft)
  on all members. The Raft registry checks the term and the generation at the time of
  the validation. An isolated minority can no longer validate a new checkpoint.
  The destination must still accept the repetition of the same `commit` without doubling its effect.
- Without a transactional sink (a `commit` that is not idempotent), the guarantee falls back to “at least
  once”. Demo: `./gradlew demo -Pdemo=stream-exactly-once`.

## Stream sources and destinations

A stream reads a `StreamSource` and writes to `StreamSink` objects. The core provides two pairs of them,
with no dependency; Kafka is in the optional module [`legio-stream-kafka`](../../legio-stream-kafka/README.md).

```java
Streams.on(legio)
        .from(TopicStreamSource.<String>of("orders", 10_000), WatermarkStrategy.none())
        .filter(line -> line.endsWith(",urgent"))
        .to(FileStreamSink.of("legio:/out/urgent"))       // rolling files, published at commit
        .start("urgent-orders");

Streams.on(legio)
        .from(FileStreamSource.of("legio:/out/urgent"), WatermarkStrategy.none())
        .to(TopicStreamSink.of("urgent", 10_000))
        .start("urgent-back");
```

- **Legio topic.** `TopicStreamSource.of(nom, capacité)` reads a `ReliableTopic` in the order of the
  sequences, from the oldest message kept (`fromNewest()`: from the next one published after the
  job starts; a recovery before the first checkpoint restarts from there, without skipping what was
  published in the meantime). The position is
  the sequence: a restarted stream resumes with no loss and no duplicate as long as the topic keeps the message.
  The topic keeps only its last `capacité` messages: a stream that falls further behind jumps to the
  oldest one kept and logs the number lost. No subscriber cursor is moved.
  Each read brings back, from the member that holds the topic, only the messages not yet read.
  `TopicStreamSink` publishes in batches of 256, and what it holds at each checkpoint (every second
  without checkpoints): **at least once** (a message can come back after a recovery).
  `ReliableTopic.publishAll(messages)` also publishes several messages in one operation.
- **Files.** `FileStreamSource.of(répertoire)` watches a directory (a `legio:` URI or a disk seen
  by all members) and reads each new visible file line by line (UTF-8), the oldest
  first; the position is file + offset, plus the finished files. `splits(n)` spreads the files
  over n subtasks, `once()` reads those that are there then ends the stream, `scanInterval(...)` sets the
  listing (1 s). On disk, a file must be written under a hidden name (`.` or `_`) then renamed;
  a Legio file appears only when whole. Move or delete the files that have been read: the position keeps the
  name of those that remain. In watch mode, a temporary absence of the directory preserves
  the names and the position in the current file, including at restart. To read a
  file again under the same name, a successful listing must have observed its deletion between
  the two versions. Symbolic links are not followed; a line of more than
  `maxLineBytes` (1 MiB by default) makes the read fail; a file name read back from a checkpoint
  that would leave the directory (`..`, separator) is refused. `FileStreamSink.of(répertoire)` writes `String.valueOf(élément)` per line
  in two-phase rolling files: one hidden file per subtask, closed and set aside at the
  checkpoint, renamed `part-<subtask>-<checkpoint>-<n>-<id>.txt` when the checkpoint is complete
  (`named(préfixe, suffixe)`, `rollBytes(...)`, 128 MiB by default). Each element is written **once**
  with checkpoints, at least once without. The directory can serve as a drop folder:
  each subtask records its last committed checkpoint in an empty hidden file
  (`.<n>-part-<subtask>-committed-<checkpoint>`), and a recovery that commits again a
  file already taken by its reader no longer fails.
- **Recreated topic.** If a topic is [destroyed](objects.md) then used again, it is another log: with a
  position kept from the former one, the new topic is read from its oldest
  message, with a warning, instead of waiting silently.
- **Kafka.** `KafkaStreamSource` (one split per partition, position = offsets, `group(...)` commits the
  offsets of the complete checkpoints, without waiting for Kafka: a refused commit is logged and the
  job continues) and `KafkaStreamSink` (idempotent producer, at least once). A kept offset that
  Kafka no longer retains is reported with a warning (number of records lost), then the
  read resumes at the oldest one.
