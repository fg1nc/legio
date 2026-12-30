package io.fginc.legio.operations;

import static io.fginc.legio.api.protocol.ServiceWire.fields;
import static io.fginc.legio.api.protocol.ServiceWire.parse;

import io.fginc.legio.api.Compute.*;
import io.fginc.legio.api.Coordination.Update;
import io.fginc.legio.api.protocol.ServiceWire;
import io.fginc.legio.operations.BatchOperations.*;
import io.fginc.legio.operations.DetachedBatches.*;
import io.fginc.legio.operations.DurableSubmissions.FrozenMap;
import io.fginc.legio.operations.StreamingOperations.*;
import java.util.List;
import java.util.Objects;

/** Fixed schemas over the fields format. No class names or code are decoded as Java objects. */
public final class ComputeWire {
    private ComputeWire() {}

    public static <T> String lines(List<T> values, java.util.function.Function<T, String> encode) {
        return values.stream().map(encode).collect(java.util.stream.Collectors.joining("\n"));
    }

    /** Reject excessive field counts before allocating split strings and decoded values. */
    public static List<String> boundedList(String line, int maximum) {
        if (!line.isEmpty()
                && (maximum == 0
                        || line.chars().filter(ch -> ch == '.').limit(maximum).count() >= maximum))
            throw new IllegalArgumentException("Too many fields");
        return parse(line);
    }

    public static List<String> read(String line, int length) {
        var fields = boundedList(line, length);
        if (fields.size() != length) throw new IllegalArgumentException("Invalid compute record");
        return fields;
    }

    public static String encode(Query v) {
        return fields(
                v.map(),
                v.where(),
                fields(v.select().toArray()),
                v.aggregate() == null ? null : v.aggregate(),
                v.field(),
                v.group());
    }

    public static Query query(String line) {
        var f = read(line, 6);
        return new Query(
                Objects.requireNonNull(f.get(0)),
                Objects.requireNonNull(f.get(1)),
                boundedList(f.get(2), 32),
                f.get(3) == null ? null : Aggregate.valueOf(f.get(3)),
                f.get(4),
                f.get(5));
    }

    public static String encode(Cell v) {
        return fields(v.type(), v.value());
    }

    public static Cell cell(String line) {
        var f = read(line, 2);
        return new Cell(CellType.valueOf(f.get(0)), f.get(1));
    }

    public static String encode(Row v) {
        return fields(lines(v.values(), ComputeWire::encode));
    }

    public static Row row(String line) {
        var f = read(line, 1);
        return new Row(f.get(0).lines().map(ComputeWire::cell).toList());
    }

    public static String encode(Table v) {
        return fields(fields(v.columns().toArray()), lines(v.rows(), ComputeWire::encode), v.next());
    }

    public static Table table(String line) {
        var f = read(line, 3);
        return new Table(parse(f.get(0)), f.get(1).lines().map(ComputeWire::row).toList(), f.get(2));
    }

    public static String encode(Description v) {
        return fields(v.key(), v.value(), v.keyBytes(), v.valueBytes(), v.encrypted(), v.error());
    }

    public static Description description(String line) {
        var f = read(line, 6);
        return new Description(
                Objects.requireNonNull(f.get(0)),
                Objects.requireNonNull(f.get(1)),
                Integer.parseInt(f.get(2)),
                Integer.parseInt(f.get(3)),
                ServiceWire.flag(f.get(4)),
                f.get(5));
    }

    public static String encode(Descriptions v) {
        return fields(lines(v.items(), ComputeWire::encode), v.next());
    }

    public static Descriptions descriptions(String line) {
        var f = read(line, 2);
        return new Descriptions(f.get(0).lines().map(ComputeWire::description).toList(), f.get(1));
    }

    public static String encode(Processor v) {
        return fields(v.mutation(), v.value());
    }

    public static Processor processor(String line) {
        var f = read(line, 2);
        return new Processor(Mutation.valueOf(f.get(0)), f.get(1));
    }

    public static String encode(Change v) {
        return fields(v.key(), v.previous());
    }

    public static Change change(String line) {
        var f = read(line, 2);
        return new Change(Objects.requireNonNull(f.get(0)), f.get(1));
    }

    public static String encode(Task v) {
        return fields(v.application(), v.className());
    }

    public static Task task(String line) {
        var f = read(line, 2);
        return new Task(Objects.requireNonNull(f.get(0)), Objects.requireNonNull(f.get(1)));
    }

    public static String encode(Destination v) {
        return fields(v.target(), v.member(), v.map(), v.key());
    }

    public static Destination destination(String line) {
        var f = read(line, 4);
        return new Destination(Target.valueOf(f.get(0)), f.get(1), f.get(2), f.get(3));
    }

    public static String encode(Answer v) {
        return fields(v.member(), v.value());
    }

    public static Answer answer(String line) {
        var f = read(line, 2);
        return new Answer(f.get(0), f.get(1));
    }

    public static String encode(Application v) {
        return fields(v.id(), v.classes(), v.bytes(), v.deployedAt());
    }

    public static Application application(String line) {
        var f = read(line, 4);
        return new Application(
                Objects.requireNonNull(f.get(0)),
                Integer.parseInt(f.get(1)),
                Long.parseLong(f.get(2)),
                Objects.requireNonNull(f.get(3)));
    }

    public static String encode(Receipt v) {
        return fields(v.id(), v.definition(), v.acceptedAt(), v.created());
    }

    public static Receipt receipt(String line) {
        var f = read(line, 4);
        return new Receipt(f.get(0), f.get(1), f.get(2), ServiceWire.flag(f.get(3)));
    }

    public static String encode(FrozenMap v) {
        return fields(v.name(), v.map(), v.entries(), v.digest());
    }

    public static FrozenMap frozenMap(String line) {
        var f = read(line, 4);
        return new FrozenMap(f.get(0), f.get(1), Long.parseLong(f.get(2)), f.get(3));
    }

    public static String encode(BatchView view) {
        return fields(
                view.state(),
                view.revision(),
                view.start(),
                view.end(),
                fields(view.history().toArray()));
    }

    public static BatchView batchView(String line) {
        var f = read(line, 5);
        var history = boundedList(f.get(4), 32);
        return new BatchView(f.get(0), f.get(1), Long.parseLong(f.get(2)), Long.parseLong(f.get(3)), history);
    }

    public static String encode(Protection v) {
        return fields(v.copies(), v.incomplete(), v.voters(), fields(v.absent().toArray()), v.machines());
    }

    public static Protection protection(String line) {
        var f = read(line, 5);
        return new Protection(
                Integer.parseInt(f.get(0)),
                Integer.parseInt(f.get(1)),
                Integer.parseInt(f.get(2)),
                boundedList(f.get(3), 64),
                Integer.parseInt(f.get(4)));
    }

    public static String encode(DurableProgress v) {
        return fields(
                v.id(),
                v.state(),
                v.owner(),
                v.attempt(),
                v.start(),
                v.end(),
                v.saved(),
                v.unsaved(),
                v.failed(),
                v.redone(),
                v.written(),
                v.savedAt(),
                v.output(),
                encode(v.protection()));
    }

    public static DurableProgress durableProgress(String line) {
        var f = read(line, 14);
        return new DurableProgress(
                Objects.requireNonNull(f.get(0)),
                Objects.requireNonNull(f.get(1)),
                f.get(2),
                Long.parseLong(f.get(3)),
                Long.parseLong(f.get(4)),
                Long.parseLong(f.get(5)),
                Long.parseLong(f.get(6)),
                Long.parseLong(f.get(7)),
                Long.parseLong(f.get(8)),
                Long.parseLong(f.get(9)),
                Long.parseLong(f.get(10)),
                Long.parseLong(f.get(11)),
                Objects.requireNonNull(f.get(12)),
                protection(f.get(13)));
    }

    public static String encode(BatchRow row) {
        return fields(row.index(), row.value(), row.failure(), row.message());
    }

    public static BatchRow batchRow(String line) {
        var f = read(line, 4);
        return new BatchRow(Long.parseLong(f.get(0)), f.get(1), f.get(2), f.get(3));
    }

    public static String encode(JobResult v) {
        return fields(v.value(), v.outputMap(), v.entries());
    }

    public static JobResult jobResult(String line) {
        var f = read(line, 3);
        return new JobResult(f.get(0), f.get(1), Long.parseLong(f.get(2)));
    }

    public static String encode(Job v) {
        return fields(
                v.id(),
                v.kind() == null ? null : v.kind(),
                v.cron(),
                v.state(),
                v.owner(),
                v.attempts(),
                v.completedSteps(),
                v.steps(),
                v.dueMillis(),
                v.error());
    }

    public static Job job(String line) {
        var f = read(line, 10);
        return new Job(
                Objects.requireNonNull(f.get(0)),
                f.get(1) == null ? null : Kind.valueOf(f.get(1)),
                f.get(2),
                Objects.requireNonNull(f.get(3)),
                f.get(4),
                Long.parseLong(f.get(5)),
                Integer.parseInt(f.get(6)),
                Integer.parseInt(f.get(7)),
                Long.parseLong(f.get(8)),
                f.get(9));
    }

    public static String encode(ScheduledRun v) {
        return fields(
                v.attempt(),
                v.dueMillis(),
                v.startedMillis(),
                v.endedMillis(),
                v.member(),
                v.result(),
                v.resultOmitted(),
                v.error());
    }

    public static ScheduledRun scheduledRun(String line) {
        var f = read(line, 8);
        return new ScheduledRun(
                Long.parseLong(f.get(0)),
                Long.parseLong(f.get(1)),
                Long.parseLong(f.get(2)),
                Long.parseLong(f.get(3)),
                Objects.requireNonNull(f.get(4)),
                f.get(5),
                ServiceWire.flag(f.get(6)),
                f.get(7));
    }

    public static String encode(Count v) {
        return fields(v.id(), v.count());
    }

    public static Count count(String line) {
        var f = read(line, 2);
        return new Count(Objects.requireNonNull(f.get(0)), Long.parseLong(f.get(1)));
    }

    public static String encode(Progress v) {
        return fields(v.id(), v.actionId(), v.status(), v.done(), v.tasks(), v.error());
    }

    public static Progress progress(String line) {
        var f = read(line, 6);
        return new Progress(
                Objects.requireNonNull(f.get(0)),
                Objects.requireNonNull(f.get(1)),
                Objects.requireNonNull(f.get(2)),
                Integer.parseInt(f.get(3)),
                Integer.parseInt(f.get(4)),
                f.get(5));
    }

    public static String encode(Outcome v) {
        return fields(v.status(), v.result(), v.expiresAt(), v.error(), v.outputMap(), v.externalEffectsPossible());
    }

    public static Outcome outcome(String line) {
        var f = read(line, 6);
        return new Outcome(
                Objects.requireNonNull(f.get(0)), f.get(1), f.get(2), f.get(3), f.get(4), ServiceWire.flag(f.get(5)));
    }

    public static String encode(Pipeline v) {
        return fields(v.name(), v.source(), v.sourceCapacity(), v.destination(), v.destinationCapacity(), v.prefix());
    }

    public static Pipeline pipeline(String line) {
        var f = read(line, 6);
        return new Pipeline(
                Objects.requireNonNull(f.get(0)),
                Objects.requireNonNull(f.get(1)),
                Integer.parseInt(f.get(2)),
                Objects.requireNonNull(f.get(3)),
                Integer.parseInt(f.get(4)),
                Objects.requireNonNull(f.get(5)));
    }

    public static String encode(Stream v) {
        return fields(v.id(), v.name(), v.status(), v.error());
    }

    public static Stream stream(String line) {
        var f = read(line, 4);
        return new Stream(
                Objects.requireNonNull(f.get(0)),
                Objects.requireNonNull(f.get(1)),
                Objects.requireNonNull(f.get(2)),
                f.get(3));
    }

    public static String encode(Update v) {
        return fields(v.map(), v.key(), v.expected(), v.value());
    }

    public static Update update(String line) {
        var f = read(line, 4);
        return new Update(Objects.requireNonNull(f.get(0)), Objects.requireNonNull(f.get(1)), f.get(2), f.get(3));
    }
}
