<!-- Keep in sync with rejected-events.fr.md. -->

# Version events and replay rejects

[Français](rejected-events.fr.md)

A producer sends an `EventSchema.Event<T>` that carries a stable identifier, a positive schema
version, the time of the event in milliseconds since the Unix epoch and a payload.
`EventSchema` calls the same function for the old versions and the current version.
It validates the data and converts it to the current format. The identifiers and the dates
stay unchanged.

Install `legio-collections` on all members for the topics and enable the stream service
on the executors. The types of the events and the migration function must be available
on these members. With the [imports of the stream client](../../legio-stream-client/README.md), on a member that runs the service,
you can for example convert amounts to cents.

```java
import io.fginc.legio.stream.api.*;
import io.fginc.legio.stream.api.EventSchema.Event;
import java.math.BigDecimal;
import java.time.Duration;

var streams = Streams.on(node);
var errors = new DeadLetters<String>("orders-invalid", 4096);
var schema = new EventSchema<String, Long>(2, event -> {
    if (event.payload() == null) throw new EventSchema.Rejected("MISSING_AMOUNT");
    try {
        var amount = new BigDecimal(event.payload());
        return (event.version() == 1 ? amount.movePointRight(2) : amount).longValueExact();
    } catch (NumberFormatException | ArithmeticException invalid) {
        throw new EventSchema.Rejected("INVALID_AMOUNT");
    }
});
var orders = streams.from(TopicStreamSource.<Event<String>>of("orders", 4096),
        WatermarkStrategy.eventTime(Event::time, Duration.ofSeconds(5)));
var job = schema.apply(orders, errors)
        .to(TopicStreamSink.of("orders-cents", 4096))
        .start("validate-orders");
```

- A version higher than 2 gives the code `UNSUPPORTED_VERSION`. For the other rejects,
  the migration must throw `EventSchema.Rejected` with a code that is not sensitive. **The queue contains
  the original events**: protect it like the source topic.
- A publication failure, an unexpected error or an event that cannot be read before the migration
  makes the subtask fail. To isolate format errors, keep an envelope that can be decoded
  and parse the payload in the function.
- Each reject is published immediately to the dedicated topic. Resuming from a checkpoint or
  a savepoint can duplicate the rejects and the outputs. Deduplicate on the business identifier.
  The publications to the two topics are not atomic.

## Examine the lag and replay an interval

```java
long offset = 0L; // durable position of the reader, supplied by the application
long behind = errors.lag(node, offset);
var page = errors.read(node, offset, 100);
for (var failure : page.messages()) {
    System.out.println(failure.event().id() + " " + failure.reason());
}
long next = page.first() + page.messages().size();
```

The lag counts the records from the requested position, before any filtering by time.
Reads move no cursor. Keep `next` after you process the page.
If the capacity is exceeded or the position is beyond the end, the reader throws an
`IllegalStateException`. In this case, check the source archive and decide explicitly
to resume from an available position.

Once the migration is corrected, create a separate repair stream. Here, `corrected` is the
new schema of type `EventSchema<String, Long>`, and `from` and `until` are `long` values.

```java
var replay = errors.replay(node, offset, from, until);
var retry = streams.from(replay, WatermarkStrategy.eventTime(Duration.ofSeconds(5)));
var repair = corrected.apply(retry, new DeadLetters<String>("orders-still-invalid", 4096))
        .to(TopicStreamSink.of("orders-cents", 4096))
        .start("repair-orders");
```

The replay freezes the end of the log when you call `replay`. It examines each entry in the order
of the topic and emits the events whose original date is in `[from, until)`, even if
these dates are not sorted. The position kept in a checkpoint is the next sequence
to examine. The frozen end does not block the rotation of the topic. Any position that expires during the
replay causes a failure. Keep the same log during the replay and size its capacity
for the whole duration of the incident. This contract covers the strict replay of the dead letter queue.
The general connector `TopicStreamSource` keeps its policy of skipping with a warning.
