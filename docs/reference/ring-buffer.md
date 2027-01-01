[Legio guides](../README.md) / [Reference](../../REFERENCE.md) · [Français](ring-buffer.fr.md)

<!-- Keep in sync with ring-buffer.fr.md. -->

# RingBuffer

The last elements added, each with a number that never changes. Reading removes nothing: every reader keeps its own
position and moves at its own pace.

## Try it

```java
static void follow(Legio legio) throws InterruptedException {
    LegioRingBuffer<String> readings = legio.ringBuffer("readings", 1_000);   // keeps the last 1,000
    long first = readings.add("12.4");
    readings.add("12.7");
    readings.readOne(first).value();                                           // 12.4

    long position = LegioRingBuffer.OLDEST;
    while (true) {
        try {
            var batch = readings.read(position, 100, Duration.ofSeconds(30));  // waits for an element
            if (batch.elements().isEmpty()) return;                            // nothing for 30 seconds
            for (var element : batch.elements()) store(element.sequence(), element.value());
            position = batch.next();
        } catch (SequenceGoneException gone) {
            position = gone.resumeAt();                                        // elements were missed
        }
    }
}

try (LegioNode node = LegioNode.start(); Legio client = Nuntius.connect(uri, token)) {
    follow(node);
    follow(client);
}
```

Run `./gradlew demo -Pdemo=ring-buffer` to see two readers follow the same buffer, one of them too slowly.

The types are `io.fginc.legio.api.Legio`, `LegioRingBuffer` and `SequenceGoneException`. The members need
the [`legio-collections`](../../legio-collections/README.md) module, all in the same version. The server includes it. For elements
other than text, give a `Codec`:

```java
LegioRingBuffer<Long> temperatures = legio.ringBuffer("temperatures", 1_000, Codec.LONG);
```

| | Data member | Lite member | Nuntius, one server | Nuntius, several servers |
|---|---|---|---|---|
| Every method | yes | yes | yes | yes |
| Condition | `legio-collections` on every member | the same | a server that offers `ringbuffer/1` | the call goes to a server that offers `ringbuffer/1` |

A ring buffer or a [topic](services.md)? A topic pushes its messages to a listener, and a member can keep the position of
a subscriber by name. A ring buffer is read by position: any element kept can be read again, a full buffer can refuse, and a reader is told
exactly what it missed.

## Rules

| Subject | Rule |
|---|---|
| Capacity | 1 to `MAX_CAPACITY`, 10,000. The first element added fixes it. A handle with another capacity throws an `IllegalArgumentException` when it is used |
| Size of an element | `MAX_ELEMENT_BYTES`, 1 MiB at most in UTF-8 |
| Size of the elements together | `MAX_BYTES`, 4 MiB at most. Beyond it the buffer is full, even below its capacity |
| Full buffer, `add(element)` | the oldest elements make room |
| Full buffer, `add(element, Overflow.REFUSE)` | answers `FULL`, -1, and changes nothing. Readers free no room |
| Order | the order of the sequences, the same for every reader |
| Batch | `read(position, max)` gives at most `max` elements, and `next()`, the position to read afterwards |
| Bounds | `bounds()` gives the oldest sequence, the newest and the number of elements, in one step. Empty: 0, -1 and 0 |
| Name shared with a map | two separate structures, with the same access rights |

What a read answers depends on the position:

| Position | Answer |
|---|---|
| `OLDEST`, -1 | from the oldest element kept |
| 0 | from the first element ever added: gone as soon as one is overwritten |
| The sequence of an element kept | from this element |
| `batch.next()` or `bounds().next()` | what was added since. Nothing yet: an empty batch, at once or at the end of the wait |
| An element overwritten or lost | `SequenceGoneException`, at once even with a wait |

The exception gives `oldest()`, the oldest sequence kept, and `resumeAt()`, the first position after the gap.
No read jumps over elements that the buffer knows it has dropped.

## Sequences

A sequence is a 64-bit number, large from the start: about 1.17 × 10¹⁷ in 2027. In JSON it is a string, because
JavaScript numbers lose digits beyond 2⁵³.

**What is promised.** Within a buffer, sequences only grow, and a sequence never names two elements. This holds after a
change of primary, after the loss of every copy, and on both sides of a network split, on the conditions below.

**How.** The primary numbers the elements one after the other. When another member becomes the primary, or when the
backups change, the next number is taken from the clock instead, far above those given before. A primary that missed the last
additions, or that starts from nothing, therefore cannot give their numbers again. The numbers also jump
without any change in the cluster, each time they complete a block of 65,536. The numbering can start anywhere in a block, so this can
come after a few elements.

**What it rests on.** The clocks of the members must agree to within the time it takes to notice a failure, a few
seconds. NTP does it. One case remains: if both sides of a split restart their numbering in the same millisecond, each begins at another
place within it, and their numbers can meet after a few thousand elements.

**What follows for your code.** Numbers jump. Consecutive elements usually have consecutive sequences, but do not
subtract sequences to count elements, and do not compute the next position yourself. `batch.next()` crosses a jump
without an exception when nothing is known to be missing.

## Failures

An addition that has been acknowledged is on the primary and on the backups that answered in time. It has the guarantees of a write
to a map [without an explicit level](maps.md#consistency-per-operation).

| What happens | What the caller gets | What to do |
|---|---|---|
| A member joins or leaves properly | nothing: the elements follow, and the numbers jump | nothing |
| The primary stops before the call is sent | the call waits for the next primary | nothing |
| The answer to a read is lost | a member asks again; Nuntius throws a `LegioException` | read the same position again |
| The answer to an addition is lost | `UnknownOutcomeException`: the element was added once, or not at all | read the end of the buffer before you add again, or accept a duplicate |
| The new primary misses the last additions | a reader that had read them gets a `SequenceGoneException` | go on from `resumeAt()` |
| Every copy is lost | `SequenceGoneException` for every known position, `resumeAt()` is 0 | go on from 0 |
| A split ends | one side keeps its elements. The readers of the other side get a `SequenceGoneException` | go on from `resumeAt()` |
| The server is older | `UnsupportedCapabilityException`, nothing has changed | update the server |
| The server refuses the access | `LegioException`, caused by an `HttpStatusException` 401 or 403 | check the rights |

One loss is silent. If the primary fails before a backup received an element, and no reader had read it, nobody can know that it
existed: the readers see a jump, without an exception. Its writer got an `UnknownOutcomeException`, or an answer if the backups did
not reply in time. `clusterInfo()` tells whether the copies are complete.

[Split-brain protection](cluster.md#split-brain-protection) keeps the smaller side of a split from accepting additions.
The elements stay in memory and are not covered by map encryption or by persistent maps.

## Cost

The whole buffer is one entry of one partition. An addition sends only the element to the primary, but the primary then rewrites the
entry and sends it to each backup. A buffer that holds 1 MiB moves about 1 MiB per addition and per backup.

- Keep a few hundred small elements when additions are frequent. The limits protect the cluster, they are not a target.
- Spread a busy flow over several buffers, one per device or per day for example.
- A read returns only the elements it asks for. A read that waits asks the primary again at least five times per second.

## Over HTTP

Nuntius uses the capability `ringbuffer/1`, which the server [announces](maps.md#capabilities-of-a-server). A server
that lacks it does not know the routes and changes nothing. The [routes](../../legio-server/README.md#structures-distribuées)
follow the rights given to the exact name: `read=readings` for `read` and `bounds`, `rw=readings` for `add`.
The Python client offers the same operations with `ring_buffer("readings", 1000)`.
