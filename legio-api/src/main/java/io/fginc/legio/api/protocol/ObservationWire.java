package io.fginc.legio.api.protocol;

import static io.fginc.legio.api.protocol.ServiceWire.fields;
import static io.fginc.legio.api.protocol.ServiceWire.parse;

import io.fginc.legio.api.Administration.Backup;
import io.fginc.legio.api.Observation.*;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.stream.Collectors;

/** Lossless structured responses for JDK-only clients. Nested records use the same framing. */
public final class ObservationWire {
    private ObservationWire() {}

    private static List<String> read(String line, int count) {
        var values = parse(line);
        if (values.size() != count) throw new IllegalArgumentException("Invalid observation");
        return values;
    }

    public static String encode(Target value) {
        return fields(value.uuid(), value.generation());
    }

    public static Target target(String line) {
        var f = read(line, 2);
        return new Target(f.get(0), Long.parseLong(f.get(1)));
    }

    public static String encode(MemberView value) {
        return fields(
                value.target() == null ? null : encode(value.target()),
                value.address(),
                value.lite(),
                value.local(),
                value.state(),
                value.primaries(),
                value.backups(),
                value.storage() == null ? null : encode(value.storage()));
    }

    public static MemberView memberView(String line) {
        var f = read(line, 8);
        return new MemberView(
                f.get(0) == null ? null : target(f.get(0)),
                f.get(1),
                ServiceWire.flag(f.get(2)),
                ServiceWire.flag(f.get(3)),
                f.get(4),
                Integer.parseInt(f.get(5)),
                Integer.parseInt(f.get(6)),
                f.get(7) == null ? null : storage(f.get(7)));
    }

    public static String encode(Storage value) {
        return fields(
                value.entries(),
                value.bytes(),
                value.backupEntries(),
                value.backupBytes(),
                value.blocks(),
                value.blockBytes());
    }

    public static Storage storage(String line) {
        var f = read(line, 6);
        return new Storage(
                Long.parseLong(f.get(0)),
                Long.parseLong(f.get(1)),
                Long.parseLong(f.get(2)),
                Long.parseLong(f.get(3)),
                Long.parseLong(f.get(4)),
                Long.parseLong(f.get(5)));
    }

    public static String encode(Snapshot value) {
        return fields(
                value.clusterName(),
                value.version(),
                value.state(),
                value.ready(),
                value.inMaintenance(),
                value.complete(),
                value.partitionCount(),
                value.backupCount(),
                value.partitionsAtRisk(),
                value.blocksAtRisk(),
                value.members().stream().map(ObservationWire::encode).collect(Collectors.joining("\n")));
    }

    public static Snapshot snapshot(String line) {
        var f = read(line, 11);
        return new Snapshot(
                f.get(0),
                f.get(1),
                f.get(2),
                ServiceWire.flag(f.get(3)),
                ServiceWire.flag(f.get(4)),
                ServiceWire.flag(f.get(5)),
                Integer.parseInt(f.get(6)),
                Integer.parseInt(f.get(7)),
                Integer.parseInt(f.get(8)),
                Long.parseLong(f.get(9)),
                f.get(10).lines().map(ObservationWire::memberView).toList());
    }

    public static String encode(Jvm value) {
        return fields(
                value.uuid(),
                value.generation(),
                value.sampledAt(),
                value.javaVersion(),
                value.uptimeMs(),
                value.cpuPercent(),
                value.heapUsed(),
                value.heapMax(),
                value.directBytes(),
                value.threads(),
                value.collections(),
                value.collectionMs());
    }

    public static Jvm jvm(String line) {
        var f = read(line, 12);
        return new Jvm(
                f.get(0),
                Long.parseLong(f.get(1)),
                Long.parseLong(f.get(2)),
                f.get(3),
                Long.parseLong(f.get(4)),
                Integer.parseInt(f.get(5)),
                Long.parseLong(f.get(6)),
                Long.parseLong(f.get(7)),
                Long.parseLong(f.get(8)),
                Integer.parseInt(f.get(9)),
                Long.parseLong(f.get(10)),
                Long.parseLong(f.get(11)));
    }

    public static String encode(Persistence value) {
        return fields(
                encode(value.observer()),
                value.phase(),
                fields(value.awaitedMembers().toArray()),
                fields(value.lostPartitions().toArray()),
                fields(value.lostMembers().toArray()),
                value.deadline());
    }

    public static Persistence persistence(String line) {
        var f = read(line, 6);
        return new Persistence(
                target(f.get(0)),
                f.get(1),
                parse(f.get(2)),
                parse(f.get(3)).stream().map(Integer::valueOf).toList(),
                parse(f.get(4)),
                f.get(5) == null ? null : Instant.parse(f.get(5)));
    }

    public static String encode(Catalog catalog) {
        return fields(
                catalog.complete(),
                catalog.maps().stream()
                        .map(item -> fields(item.name(), encode(item.health())))
                        .collect(Collectors.joining("\n")));
    }

    public static Catalog catalog(String line) {
        var f = read(line, 2);
        return new Catalog(
                ServiceWire.flag(f.get(0)),
                f.get(1)
                        .lines()
                        .map(item -> {
                            var pair = read(item, 2);
                            return new MapHealth(pair.get(0), health(pair.get(1)));
                        })
                        .toList());
    }

    public static String encode(Listing page) {
        return fields(
                page.matched(),
                page.offset(),
                page.limit(),
                page.more(),
                page.columns(),
                page.rows().stream().map(row -> fields(row.key(), row.value())).collect(Collectors.joining("\n")));
    }

    public static Listing listing(String line) {
        var f = read(line, 6);
        return new Listing(
                f.get(0) == null ? null : Long.valueOf(f.get(0)),
                Integer.parseInt(f.get(1)),
                Integer.parseInt(f.get(2)),
                ServiceWire.flag(f.get(3)),
                Columns.valueOf(f.get(4)),
                f.get(5)
                        .lines()
                        .map(item -> {
                            var pair = read(item, 2);
                            return new MapRow(pair.get(0), pair.get(1));
                        })
                        .toList());
    }

    public static String encode(Health value) {
        return fields(
                encode(value.observer()),
                value.hasQuorum(),
                value.entries(),
                value.backupEntries(),
                value.memoryBytes(),
                value.hits(),
                value.misses(),
                value.puts(),
                value.removals(),
                value.expirations(),
                value.evictions(),
                value.processorRuns(),
                value.events(),
                value.listeners(),
                value.pendingStoreWrites());
    }

    public static Health health(String line) {
        var f = read(line, 15);
        return new Health(
                target(f.get(0)),
                ServiceWire.flag(f.get(1)),
                Long.parseLong(f.get(2)),
                Long.parseLong(f.get(3)),
                Long.parseLong(f.get(4)),
                Long.parseLong(f.get(5)),
                Long.parseLong(f.get(6)),
                Long.parseLong(f.get(7)),
                Long.parseLong(f.get(8)),
                Long.parseLong(f.get(9)),
                Long.parseLong(f.get(10)),
                Long.parseLong(f.get(11)),
                Long.parseLong(f.get(12)),
                Long.parseLong(f.get(13)),
                Long.parseLong(f.get(14)));
    }

    public static String encode(Route value) {
        return fields(encode(value.observer()), value.partition(), value.ownerUuid());
    }

    public static Route route(String line) {
        var f = read(line, 3);
        return new Route(target(f.get(0)), Integer.parseInt(f.get(1)), f.get(2));
    }

    public static String encode(Index value) {
        return fields(value.path(), value.type());
    }

    public static Index index(String line) {
        var f = read(line, 2);
        return new Index(f.get(0), f.get(1));
    }

    public static String encode(Maintenance value) {
        return fields(
                encode(value.observer()),
                value.phase(),
                value.partitions(),
                value.blocks(),
                value.blockBytes(),
                value.checkedAt(),
                value.reason());
    }

    public static Maintenance maintenance(String line) {
        var f = read(line, 7);
        return new Maintenance(
                target(f.get(0)),
                f.get(1),
                Integer.parseInt(f.get(2)),
                Long.parseLong(f.get(3)),
                Long.parseLong(f.get(4)),
                Long.parseLong(f.get(5)),
                f.get(6));
    }

    public static String encode(Destination value) {
        return fields(
                value.uuid(),
                value.address(),
                value.copies(),
                value.primaries(),
                value.liveBytes(),
                value.blockBytes(),
                value.nativeBytes());
    }

    public static Destination destination(String line) {
        var f = read(line, 7);
        return new Destination(
                f.get(0),
                f.get(1),
                Integer.parseInt(f.get(2)),
                Integer.parseInt(f.get(3)),
                Long.parseLong(f.get(4)),
                Long.parseLong(f.get(5)),
                Long.parseLong(f.get(6)));
    }

    public static String encode(Plan value) {
        return fields(
                value.target() == null ? null : encode(value.target()),
                value.checkedAt(),
                value.destinations().stream().map(ObservationWire::encode).collect(Collectors.joining("\n")),
                value.reason());
    }

    public static Plan plan(String line) {
        var f = read(line, 4);
        return new Plan(
                f.get(0) == null ? null : target(f.get(0)),
                Long.parseLong(f.get(1)),
                f.get(2).lines().map(ObservationWire::destination).toList(),
                f.get(3));
    }

    public static String encode(Backup value) {
        return fields(
                value.name(),
                value.createdAt(),
                value.partitions(),
                fields(value.maps().toArray()),
                value.entries(),
                value.bytes(),
                value.took(),
                value.directory());
    }

    public static Backup backup(String line) {
        var f = read(line, 8);
        return new Backup(
                f.get(0),
                f.get(1) == null ? null : Instant.parse(f.get(1)),
                Integer.parseInt(f.get(2)),
                parse(f.get(3)),
                Long.parseLong(f.get(4)),
                Long.parseLong(f.get(5)),
                f.get(6) == null ? null : Duration.parse(f.get(6)),
                f.get(7));
    }
}
