package io.fginc.legio.bench;

import io.fginc.legio.LegioConfig;
import io.fginc.legio.LegioNode;
import io.fginc.legio.MemberContext;
import io.fginc.legio.TestPorts;
import io.fginc.legio.dataset.api.Datasets;
import io.fginc.legio.dataset.api.Row;
import io.fginc.legio.jdbc.server.JdbcServer;
import io.fginc.legio.stream.api.MapChangeSource;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.util.Arrays;
import java.util.Locale;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLongArray;
import java.util.function.BooleanSupplier;

/// The client and the consumer use the same monotonic clock. No cross-JVM clock correction.
public final class JdbcCdc {
    private static final String LOOPBACK = "127.0.0.1";
    private static final int PARTITIONS = 13;
    private static final int BATCH = 20;
    private static final String PLAIN = "plainorders";
    private static final String WATCHED = "watchedorders";
    private static final String CURSOR = "verification";
    private static final MapChangeSource<Long, Row> CHANGES = new MapChangeSource<>(WATCHED, 512);

    private JdbcCdc() {}

    private static LegioNode member(String name, int port, int seed) {
        return LegioNode.start(LegioConfig.builder()
                .clusterName(name)
                .bindAddress(LOOPBACK)
                .publicAddress(LOOPBACK)
                .port(port)
                .portAutoIncrement(false)
                .backupCount(1)
                .partitionCount(PARTITIONS)
                .persistIdentity(false)
                .banner(false)
                .multicast(false)
                .seeds(LOOPBACK + ":" + seed)
                .service(Datasets.SERVICE)
                .build());
    }

    private static void await(BooleanSupplier done) throws InterruptedException {
        long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(90);
        while (!done.getAsBoolean()) {
            if (System.nanoTime() > until) throw new IllegalStateException("Cluster or collector timeout");
            Thread.sleep(25);
        }
    }

    private static void ready(LegioNode node) throws InterruptedException {
        await(() -> node.isReady()
                && node.members().size() == 3
                && node.serviceDirectory().targets(Datasets.SERVICE).size() == 3
                && node.info().partitionsAtRisk() == 0);
        var context = MemberContext.of(node);
        await(() -> {
            context.watchSide();
            return context.side().settled();
        });
    }

    private static void worker(String[] args) throws Exception {
        try (var node = member(args[1], Integer.parseInt(args[2]), Integer.parseInt(args[3]))) {
            ready(node);
            var control = node.<String, Integer>memberMap("benchcontrol");
            if (args[0].equals("gateway")) {
                try (var server = JdbcServer.on(node)
                        .bind(new InetSocketAddress(LOOPBACK, 0))
                        .localTables()
                        .writableTables("", PLAIN, WATCHED)
                        .start()) {
                    control.put("port", server.address().getPort());
                    System.in.read();
                }
            } else {
                if (System.in.read() < 0) return;
                try (var capture = CHANGES.autoCapture(node)) {
                    capture.ready().toCompletableFuture().get(60, TimeUnit.SECONDS);
                    control.put("ready", 1);
                    System.in.read();
                }
            }
        }
    }

    private static final class Peer implements AutoCloseable {
        private final Process process;
        private boolean killed;

        Peer(Process process) {
            this.process = process;
        }

        void kill() throws InterruptedException {
            if (!process.isAlive()) throw new IllegalStateException("Collector already stopped");
            process.destroyForcibly();
            if (!process.waitFor(10, TimeUnit.SECONDS)) throw new IllegalStateException("Collector still alive");
            killed = true;
        }

        static Peer start(String role, String name, int port, int seed) throws IOException {
            return new Peer(new ProcessBuilder(
                            Path.of(System.getProperty("java.home"), "bin", "java")
                                    .toString(),
                            "-Xmx512m",
                            "-XX:ActiveProcessorCount=2",
                            "-cp",
                            System.getProperty("java.class.path"),
                            JdbcCdc.class.getName(),
                            role,
                            name,
                            Integer.toString(port),
                            Integer.toString(seed))
                    .redirectError(ProcessBuilder.Redirect.INHERIT)
                    .redirectOutput(ProcessBuilder.Redirect.INHERIT)
                    .start());
        }

        void begin() throws IOException {
            process.getOutputStream().write(1);
            process.getOutputStream().flush();
        }

        @Override
        public void close() throws IOException {
            if (killed) return;
            try {
                process.getOutputStream().close();
                if (!process.waitFor(15, TimeUnit.SECONDS)) throw new IOException("Member shutdown timeout");
                if (process.exitValue() != 0) throw new IOException("Member failed with code " + process.exitValue());
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                throw new IOException(interrupted);
            } finally {
                if (process.isAlive()) process.destroyForcibly();
            }
        }
    }

    public static void main(String[] args) throws Exception {
        if (args.length > 0 && (args[0].equals("gateway") || args[0].equals("collector"))) {
            worker(args);
            return;
        }
        boolean failover = args.length == 1 && args[0].equals("failover");
        int rows = !failover && args.length > 0 ? Integer.parseInt(args[0]) : 200;
        int rounds = args.length > 1 ? Integer.parseInt(args[1]) : 4;
        if (rows < 20 || rows > 10000 || rows % BATCH != 0 || rounds < 1 || rounds > 50)
            throw new IllegalArgumentException("Expected 20..10000 rows in multiples of 20 and 1..50 rounds");
        int[] ports = TestPorts.free(3);
        String cluster = "jdbc-cdc-" + UUID.randomUUID();
        try (var node = member(cluster, ports[0], ports[0]);
                var gateway = Peer.start("gateway", cluster, ports[1], ports[0]);
                var collector = Peer.start("collector", cluster, ports[2], ports[0])) {
            ready(node);
            var control = node.<String, Integer>memberMap("benchcontrol");
            await(() -> control.get("port") != null);
            System.out.printf(
                    "members=%d pids=%d,%d,%d partitions=%d backup=1 java=%s%n",
                    node.members().size(),
                    ProcessHandle.current().pid(),
                    gateway.process.pid(),
                    collector.process.pid(),
                    PARTITIONS,
                    Runtime.version());
            try (var connection = DriverManager.getConnection("jdbc:legio://" + LOOPBACK + ":" + control.get("port"));
                    var ddl = connection.createStatement()) {
                for (var name : new String[] {PLAIN, WATCHED})
                    ddl.executeUpdate("CREATE TABLE " + name + " (id BIGINT PRIMARY KEY, label VARCHAR(32) NOT NULL)");
                collector.begin();
                await(() -> control.get("ready") != null);
                for (int p = 0; p < PARTITIONS; p++) {
                    if (CHANGES.consume(node, CURSOR, p, 16, e -> {
                                if (e.kind() != MapChangeSource.Kind.BEGIN && e.kind() != MapChangeSource.Kind.READY)
                                    throw new IllegalStateException("Unexpected initial record " + e.kind());
                            })
                            != 2) throw new IllegalStateException("Incomplete image");
                }
                if (failover) {
                    failover(node, collector, ports[2], ddl);
                    return;
                }
                var subscriber = CHANGES.subscriber(node, CURSOR);
                boolean compare = args.length == 3 && args[2].equals("compare");
                if (args.length > 2 && !compare) throw new IllegalArgumentException("Expected [rows rounds [compare]]");
                System.out.println(
                        "round,reader,batch,rows,rows_per_s,call_p50_ms,call_p95_ms,cdc_p50_ms,cdc_p95_ms,drain_ms");
                long base = 0;
                for (int round = 0; round <= rounds; round++) {
                    int count = round == 0 ? 40 : rows;
                    for (int size : new int[] {1, BATCH}) {
                        boolean first = round % 2 == 0;
                        if (compare) {
                            measure(node, connection, base, count, size, true, first ? subscriber : null, round);
                            measure(
                                    node,
                                    connection,
                                    base + count,
                                    count,
                                    size,
                                    true,
                                    first ? null : subscriber,
                                    round);
                            base += count * 2L;
                        } else {
                            measure(node, connection, base, count, size, first, subscriber, round);
                            measure(node, connection, base, count, size, !first, subscriber, round);
                            base += count;
                        }
                    }
                }
                for (var name : new String[] {PLAIN, WATCHED}) {
                    try (var result = ddl.executeQuery("SELECT count(*) FROM " + name)) {
                        if (!result.next() || result.getLong(1) != (compare && name.equals(PLAIN) ? 0 : base))
                            throw new IllegalStateException("Incorrect count " + name);
                    }
                }
                for (int p = 0; p < PARTITIONS; p++) {
                    var progress = CHANGES.progress(node, CURSOR, p);
                    if (!progress.available() || progress.end() != progress.next())
                        throw new IllegalStateException("CDC offset mismatch");
                }
                ready(node);
                System.out.println(
                        "verified rows watched=" + base + ", plain=" + (compare ? 0 : base) + ", CDC backlog=0");
            }
        }
    }

    // Lose the actual primary for this row and the elected collector in the same process.
    private static void failover(LegioNode node, Peer collector, int port, java.sql.Statement sql) throws Exception {
        var orders = node.<Long, Row>memberMap(WATCHED);
        long key = java.util.stream.LongStream.range(1, 10000)
                .filter(k -> orders.ownerOf(k).orElseThrow().port() == port)
                .findFirst()
                .orElseThrow();
        int partition = orders.partitionOf(key);
        try (var standby = CHANGES.autoCapture(node)) {
            await(() -> MemberContext.of(node).side().settled());
            var image = new Image(node, key);
            if (sql.executeUpdate("INSERT INTO " + WATCHED + " VALUES (" + key + ", 'first')") != 1)
                throw new IllegalStateException("Missing insert");
            await(() -> image.matches(partition, "first"));
            if (standby.active() || image.reset) throw new IllegalStateException("Unexpected takeover");
            long started = System.nanoTime();
            collector.kill();
            await(() -> node.members().size() == 2 && node.isReady() && standby.active());
            standby.ready().toCompletableFuture().get(60, TimeUnit.SECONDS);
            await(() -> image.matches(partition, "first") && image.reset);
            long recovered = System.nanoTime();
            if (sql.executeUpdate("UPDATE " + WATCHED + " SET label = 'second' WHERE id = " + key) != 1)
                throw new IllegalStateException("Missing update");
            await(() -> image.matches(partition, "second"));
            if (sql.executeUpdate("DELETE FROM " + WATCHED + " WHERE id = " + key) != 1)
                throw new IllegalStateException("Missing delete");
            await(() -> image.matches(partition, null));
            if (!image.deleted || !standby.active()) throw new IllegalStateException("Incomplete recovery");
            System.out.printf(
                    "verified failover partition=%d recovery_ms=%d RESET UPSERT READY UPDATE DELETE%n",
                    partition, TimeUnit.NANOSECONDS.toMillis(recovered - started));
        }
    }

    private static final class Image {
        private final long key;
        private boolean ready = true;
        private boolean reset;
        private boolean deleted;
        private String label;

        private final MapChangeSource<Long, Row>.Subscriber subscriber;

        Image(LegioNode node, long key) {
            this.key = key;
            subscriber = CHANGES.subscriber(node, CURSOR);
        }

        boolean matches(int partition, String expected) {
            subscriber.poll(128, event -> {
                if (event.partition() != partition) return;
                switch (event.kind()) {
                    case BEGIN -> throw new IllegalStateException("Lost original log");
                    case RESET -> {
                        reset = true;
                        ready = false;
                        label = null;
                    }
                    case READY -> ready = true;
                    case UPSERT, DELETE -> {
                        if (event.key() != key) throw new IllegalStateException("Unexpected key");
                        deleted = event.kind() == MapChangeSource.Kind.DELETE;
                        label = deleted ? null : (String) event.value().get("label");
                    }
                }
            });
            return ready && java.util.Objects.equals(label, expected);
        }
    }

    private static void measure(
            LegioNode node,
            Connection connection,
            long base,
            int rows,
            int batch,
            boolean watched,
            MapChangeSource<Long, Row>.Subscriber subscriber,
            int round)
            throws Exception {
        long[] calls = new long[rows / batch];
        var sent = new AtomicLongArray(rows);
        var delivery = new long[rows];
        var table = watched ? WATCHED : PLAIN;
        try (var statement = connection.prepareStatement("INSERT INTO " + table + " VALUES (?,?)");
                var workers = java.util.concurrent.Executors.newVirtualThreadPerTaskExecutor()) {
            var reader = watched ? workers.submit(() -> consume(node, base, sent, delivery, subscriber)) : null;
            try {
                long start = System.nanoTime();
                for (int i = 0; i < rows; i += batch) {
                    for (int j = i; j < i + batch; j++) {
                        statement.setLong(1, base + j);
                        statement.setString(2, "order-" + (base + j));
                        if (batch > 1) statement.addBatch();
                    }
                    long begin = System.nanoTime();
                    if (watched) for (int j = i; j < i + batch; j++) sent.set(j, begin);
                    if (batch == 1) {
                        if (statement.executeUpdate() != 1) throw new IllegalStateException("Incorrect update count");
                    } else {
                        int[] counts = statement.executeBatch();
                        if (counts.length != batch) throw new IllegalStateException("Incomplete batch");
                        for (int count : counts)
                            if (count != 1) throw new IllegalStateException("Incorrect batch update");
                    }
                    calls[i / batch] = System.nanoTime() - begin;
                }
                long finish = System.nanoTime();
                long drained = reader == null ? finish : reader.get(90, TimeUnit.SECONDS);
                Arrays.sort(calls);
                Arrays.sort(delivery);
                if (round > 0)
                    System.out.printf(
                            Locale.ROOT,
                            "%d,%s,%d,%d,%.2f,%.3f,%.3f,%s,%s,%s%n",
                            round,
                            !watched ? "none" : subscriber == null ? "single" : "grouped",
                            batch,
                            rows,
                            rows * 1e9 / (finish - start),
                            percentile(calls, 50),
                            percentile(calls, 95),
                            ms(watched, percentile(delivery, 50)),
                            ms(watched, percentile(delivery, 95)),
                            ms(watched, Math.max(0, drained - finish) / 1e6));
            } finally {
                if (reader != null) reader.cancel(true);
            }
        }
    }

    private static String ms(boolean measured, double value) {
        return measured ? String.format(Locale.ROOT, "%.3f", value) : "";
    }

    private static double percentile(long[] sorted, int percentile) {
        return sorted[(sorted.length * percentile + 99) / 100 - 1] / 1e6;
    }

    private static long consume(
            LegioNode node,
            long base,
            AtomicLongArray sent,
            long[] delivery,
            MapChangeSource<Long, Row>.Subscriber subscriber)
            throws InterruptedException {
        int received = 0;
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(120);
        while (received < delivery.length) {
            if (Thread.interrupted()) throw new InterruptedException();
            if (System.nanoTime() >= deadline)
                throw new IllegalStateException("CDC stalled after " + received + " changes");
            int before = received;
            java.util.function.Consumer<MapChangeSource.Change<Long, Row>> verify = event -> {
                long now = System.nanoTime();
                if (event.kind() != MapChangeSource.Kind.UPSERT)
                    throw new IllegalStateException("Unexpected " + event.kind());
                int i = Math.toIntExact(event.key() - base);
                if (i < 0
                        || i >= delivery.length
                        || sent.get(i) == 0
                        || delivery[i] != 0
                        || !event.key().equals(event.value().get("id"))
                        || !("order-" + event.key()).equals(event.value().get("label")))
                    throw new IllegalStateException("Missing, duplicate or invalid row " + event.key());
                delivery[i] = now - sent.get(i);
            };
            if (subscriber != null) {
                received += Math.toIntExact(subscriber.poll(128, verify));
            } else {
                for (int p = 0; p < PARTITIONS; p++) {
                    received += CHANGES.consume(node, CURSOR, p, 128, verify);
                }
            }
            if (received == before) Thread.sleep(1);
        }
        return System.nanoTime();
    }
}
