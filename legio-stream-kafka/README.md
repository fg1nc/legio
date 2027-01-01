<!-- Keep in sync with README.fr.md. -->

# legio-stream-kafka

[Français](README.fr.md)

The Kafka connector (JPMS module `io.fginc.legio.stream.kafka`) brings the core,
slf4j and `kafka-clients` with its compression libraries zstd, lz4 and
snappy. Add [`legio-stream`](../legio-stream/README.md) to the members
that run the stream and enable `service(Streams.SERVICE)`. The connector
then announces `stream.kafka@1` there.

To submit remotely, install the connector and
[`legio-stream-client`](../legio-stream-client/README.md) on the requester.
The coordinator lists the Kafka partitions. Each executor must have
[all the capabilities of the plan](../legio-stream/README.md#place-the-operators).

```java
Streams.on(legio)
        .from(KafkaStreamSource.<String, String>of("broker:9092", "orders").group("legio-orders"),
                WatermarkStrategy.none())
        .map(KafkaRecord::value)
        .to(KafkaStreamSink.<String>of("broker:9092", "orders-clean"))
        .start("orders-clean");
```

- **Source.** Each partition of the topics is a split, read by a subtask with its own
  consumer assigned to the partition (no group rebalancing). The position is the offset of the
  next record: a restarted stream resumes at the offsets of its last checkpoint, with
  no loss and no duplicate. Each `KafkaRecord` (topic, partition, offset, timestamp, key, value) is emitted
  with its Kafka timestamp as event time. A partition that was never read starts from the offset
  committed by the group (`group(...)`), otherwise from the oldest record (`fromLatest()`: from the
  end). With a group, each complete checkpoint commits its offsets to the group (lag tracking).
  Keys and values are `String` by default; any consumer setting goes through `property(...)`.
- **Destination.** Idempotent producer, `acks=all`: each element is sent when it is written,
  `prepare` waits for the acknowledgment from Kafka and fails if a send failed. Value `String.valueOf(element)`,
  null key, unless you use `keyedBy(...)` and `values(...)`.
- **Guarantee of the destination: at least once.** kafka-clients 4.4 does not allow a new
  producer to finish a transaction prepared before a stop (the two-phase API of KIP-939,
  `initTransactions(keepPreparedTxn)`, `prepareTransaction()`, `completeTransaction(...)`, is not
  public): a checkpoint could not be committed after a restart. After a recovery, the
  records written since the last checkpoint are sent again.
- **Tests.** An embedded KRaft broker (`kafka-test-common-runtime`, in `testImplementation`); they
  also pass on Windows (the files of the broker stay in `build/kafka`, locked for a moment
  after the stop).
