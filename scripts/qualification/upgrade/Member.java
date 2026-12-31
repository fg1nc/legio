import app.Order;
import app.Slow;
import app.Tick;
import io.fginc.legio.EntryProcessor;
import io.fginc.legio.LegioConfig;
import io.fginc.legio.LegioConfig.PersistenceSync;
import io.fginc.legio.LegioMap;
import io.fginc.legio.LegioNode;
import io.fginc.legio.MapConfig;
import io.fginc.legio.Topology;
import io.fginc.legio.batch.Batch;
import io.fginc.legio.batch.DurableBatch;
import io.fginc.legio.batch.DurableBatches;
import io.fginc.legio.files.api.LegioFiles;
import io.fginc.legio.operations.DetachedBatches;
import io.fginc.legio.spi.KeyProvider;
import java.io.BufferedReader;
import java.io.ByteArrayOutputStream;
import java.io.InputStreamReader;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.time.Duration;
import java.util.Base64;
import java.util.Collection;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BiFunction;

/**
 * A member driven by the lines of its standard input. It is compiled once against the published version
 * and runs on both: a method that no longer links is an incompatibility too. The commands that need the
 * new version are in {@code Newer}.
 *
 * <p>Arguments: name, data directory, port, seeds. Each command answers lines {@code @@name<TAB>value}, then {@code @@}.
 */
final class Member {
    private static final PrintStream OUT = new PrintStream(System.out, true, StandardCharsets.UTF_8);
    private static final List<String> PERSISTENT = List.of("orders", "offheap-rows", "secret", "texts");

    private final LegioNode node;
    private final Path dir;

    private Member(LegioNode node, Path dir) {
        this.node = node;
        this.dir = dir;
    }

    interface Action {
        Object run() throws Exception;
    }

    public static void main(String[] args) throws Exception {
        String name = args[0];
        Path dir = Path.of(args[1]);
        String key = Base64.getEncoder()
                .encodeToString("an example key, 32 bytes long...".getBytes(StandardCharsets.US_ASCII));
        var config = LegioConfig.builder()
                .clusterName(args[4])
                .nodeId(name)
                .dataDir(dir.resolve(name))
                .port(Integer.parseInt(args[2]))
                .portAutoIncrement(false)
                .bindAddress("127.0.0.1")
                .publicAddress("127.0.0.1")
                .multicast(false)
                .seeds(args[3].split(","))
                .banner(false)
                .partitionCount(31)
                .cpVoters("A", "B", "C")
                .cpSnapshotEntries(40) // a snapshot, and entries after it
                .operationTimeout(Duration.ofSeconds(5)) // what a request that the other version refuses lasts
                .cpSessionTtl(Duration.ofSeconds(20))
                .topology(Topology.of("", "machine-" + name))
                .service(Batch.COORDINATION)
                .service(LegioFiles.SERVICE)
                .javaSerializationAllow("Member*", "app.*", "Newer*")
                .persistentMaps("orders", "offheap-*", "texts", "objects*", "results*")
                .offHeapMaps("offheap-*")
                .offHeapMaxBytes(64L << 20)
                .map(
                        "orders",
                        MapConfig.builder()
                                .index("amount", MapConfig.IndexType.SORTED)
                                .build())
                .map(
                        "secret",
                        MapConfig.builder().persistent(true).encrypted(true).build())
                .keyProvider(KeyProvider.fromEnvironment(
                        Map.of("LEGIO_KEY_K1", key, "LEGIO_KEY_CURRENT", "k1", "LEGIO_HMAC_KEY", key)))
                .persistenceSync(PersistenceSync.ALWAYS)
                .persistenceLogBytes(4096) // snapshots of partitions, and journals after them
                .fileStorage(LegioConfig.FileStorage.DISK);
        try (var node = LegioNode.start(config.build())) {
            var member = new Member(node, dir);
            var in = new BufferedReader(new InputStreamReader(System.in, StandardCharsets.UTF_8));
            for (String line = in.readLine(); line != null && !line.equals("quit"); line = in.readLine()) {
                try {
                    member.run(line.split(" "));
                } catch (Throwable failure) {
                    say("error", text(failure));
                }
                OUT.println("@@");
            }
        }
        OUT.println("@@");
    }

    static void say(String name, Object value) {
        OUT.println("@@" + name + "\t" + String.valueOf(value).replace('\n', ' '));
    }

    private static String text(Throwable failure) {
        return failure.getClass().getSimpleName() + ": " + failure.getMessage()
                + (failure.getCause() == null ? "" : " / " + text(failure.getCause()));
    }

    private void run(String[] command) throws Exception {
        switch (command[0]) {
            case "state" -> state();
            case "fill" -> fill();
            case "digest" -> digest();
            case "cp-fill" -> cpFill();
            case "cp-hold" -> cpHold();
            case "cp-digest" -> cpDigest();
            case "map" -> say(command[1], digest(node.memberMap(command[1]).entrySet()));
            case "permits" ->
                say("free permits", node.cp().semaphore(command[1]).availablePermits());
            case "volatile-fill" -> volatileFill();
            case "volatile-digest" -> volatileDigest();
            case "batch" -> batch(command[1], Long.parseLong(command[2]), Long.parseLong(command[3]));
            case "batch-status" -> batchStatus(command[1]);
            case "backup" -> say("entries", node.backupMaps(Path.of(command[1])).entries());
            case "restore" ->
                say("entries", node.restoreMaps(Path.of(command[1])).entries());
            case "probe" -> new Probe(command[1]).run();
            case "check" -> new Probe(command[1]).check();
            default ->
                Class.forName("Newer")
                        .getDeclaredMethod("run", LegioNode.class, String[].class)
                        .invoke(null, node, command);
        }
    }

    private void state() {
        var info = node.info();
        say("version", info.version());
        say("members", node.members().size());
        say("ready", node.isReady());
        say("redundancy", info.redundancy());
        say("phase", node.persistence().phase());
        say("lost", node.persistence().lostPartitions());
        say(
                "cp",
                node.cp().groups().stream()
                        .map(group -> group.name() + "=" + group.role() + "/"
                                + (group.leader() == null ? "-" : group.leader().uuid()))
                        .toList());
        say(
                "cp-snapshot",
                node.cp().groups().stream()
                        .mapToLong(group -> group.snapshotIndex())
                        .max()
                        .orElse(-1));
        say(
                "blocks",
                info.members().stream()
                        .filter(member -> member.local())
                        .mapToLong(member -> member.storage()
                                .map(storage -> storage.blocks())
                                .orElse(-1L))
                        .sum());
    }

    // --- what the disks keep ---------------------------------------------------------------------------

    /** Writes, overwrites, removals and lifetimes, so that journals and snapshots hold each kind of record. */
    private void fill() {
        var orders = node.<String, Order>memberMap("orders");
        var offHeap = node.<Integer, String>memberMap("offheap-rows");
        var secret = node.<String, String>memberMap("secret");
        var texts = node.map("texts");
        for (int r = 0; r < 3; r++) {
            int round = r;
            try (var threads =
                    Executors.newThreadPerTaskExecutor(Thread.ofVirtual().factory())) {
                for (int k = 0; k < 300; k++) {
                    int i = k;
                    threads.submit(() -> orders.set("o" + i, new Order("customer-" + i % 17, i * 100L + round)));
                    threads.submit(() -> offHeap.set(i, "row " + i + " of round " + round));
                    threads.submit(() -> secret.set("s" + i, "sealed " + i + "/" + round));
                    threads.submit(() -> texts.put("t" + i, "x".repeat(i % 40 + round)));
                }
            }
        }
        for (int i = 0; i < 300; i += 7) {
            orders.remove("o" + i);
            offHeap.remove(i);
            secret.remove("s" + i);
        }
        orders.put("lasting", new Order("a day", 1), Duration.ofDays(1));
        orders.put("fleeting", new Order("a second", 1), Duration.ofSeconds(1));
        say("written", 4 * 300 * 3);
    }

    private void digest() throws Exception {
        for (String map : PERSISTENT) say(map, digest(node.memberMap(map).entrySet()));
        say(
                "orders where amount > 15000",
                node.<String, Order>memberMap("orders")
                        .keySet((key, order) -> order.amount() > 15_000)
                        .size());
        say("orders pages", pages());
    }

    private int pages() {
        var seen = new TreeSet<String>();
        String cursor = null;
        do {
            var page = node.<String, Order>memberMap("orders").page(cursor, 50);
            page.items().forEach(entry -> seen.add(entry.getKey()));
            cursor = page.next();
        } while (cursor != null);
        return seen.size();
    }

    /** The number of entries and a hash of their sorted texts. */
    private static String digest(Collection<? extends Map.Entry<?, ?>> entries) throws Exception {
        var sorted = new TreeMap<String, String>();
        entries.forEach(entry -> sorted.put(String.valueOf(entry.getKey()), String.valueOf(entry.getValue())));
        return sorted.size() + ":" + hash(sorted.toString().getBytes(StandardCharsets.UTF_8));
    }

    private static String hash(byte[] bytes) throws Exception {
        return HexFormat.of()
                .formatHex(MessageDigest.getInstance("SHA-256").digest(bytes))
                .substring(0, 16);
    }

    // --- CP state ----------------------------------------------------------------------------------------

    private void cpFill() {
        var cp = node.cp();
        cp.atomicLong("sequence").set(1_000);
        for (int i = 0; i < 60; i++) cp.atomicLong("sequence").incrementAndGet();
        cp.atomicLong("other").set(-3);
        cp.atomicLong("other").addAndGet(-2);
        cp.semaphore("slots").init(5);
        cp.semaphore("slots").acquire(2);
        cp.semaphore("slots").release(2);
        var limits = cp.<String, Long>map("limits");
        for (int i = 0; i < 20; i++) limits.put("limit-" + i, i * 10L);
        limits.remove("limit-3");
        limits.transact(tx -> {
            tx.put("limit-1", tx.get("limit-1") - 5);
            tx.put("limit-2", tx.get("limit-2") + 5);
        });
        long token = cp.lock("closing").lock();
        cp.lock("closing").unlock();
        say("token", token);
    }

    /** Keeps a lock and permits: the state at the stop then holds a session. */
    private void cpHold() {
        say("held token", node.cp().lock("held").lock());
        node.cp().semaphore("slots").acquire(3);
        say("held permits", 3);
    }

    private void cpDigest() {
        var cp = node.cp();
        say("sequence", cp.atomicLong("sequence").get());
        say("other", cp.atomicLong("other").get());
        say("slots", cp.semaphore("slots").availablePermits());
        say("held", cp.lock("held").isLocked());
        var limits = cp.<String, Long>map("limits");
        var all = new TreeMap<String, Long>();
        limits.keySet().forEach(key -> all.put(key, limits.get(key)));
        say("limits", all);
        long token = cp.lock("closing").tryLock(Duration.ofSeconds(5));
        if (token > 0) cp.lock("closing").unlock();
        say("next token", token);
    }

    // --- what lives in memory only -----------------------------------------------------------------------

    private void volatileFill() throws Exception {
        for (int i = 0; i < 10; i++) {
            node.queue("work", 100).offer("job-" + i);
            node.topic("news", 100).publish("message-" + i);
            node.crdtSet("tags").add("tag-" + i);
            node.counter("visits").incrementAndGet();
            node.replicatedMap("rates").put("r" + i, "" + i);
        }
        Files.write(file(LegioFiles.fileSystem(node)), new byte[3 << 20]);
        node.jobs().schedule("nightly", "0 3 * * *", new Tick());
        node.applications().deploy("app-v1", Map.of("app.Tick", classBytes()));
        say("filled", 10);
    }

    private static Path file(java.nio.file.FileSystem files) {
        return files.getPath("/reports/zeros.bin");
    }

    private static byte[] classBytes() throws Exception {
        try (var in = Tick.class.getResourceAsStream("Tick.class")) {
            return in.readAllBytes();
        }
    }

    private void volatileDigest() {
        say(
                "queue",
                attempt(() -> node.queue("work", 100).size() + " first "
                        + node.queue("work", 100).peek()));
        say(
                "topic",
                attempt(() -> node.<String>memberTopic("news", 100)
                        .read(0, 100)
                        .messages()
                        .size()));
        say("set", attempt(() -> new TreeSet<>(node.crdtSet("tags").values()).size()));
        say("counter", attempt(() -> node.counter("visits").get()));
        say("replicated map", attempt(() -> node.replicatedMap("rates").size()));
        say("file", attempt(() -> hash(Files.readAllBytes(file(LegioFiles.fileSystem(node))))));
        say(
                "schedule",
                attempt(() -> node.jobs().registrations().stream()
                        .map(job -> job.id())
                        .filter("nightly"::equals)
                        .toList()));
        say(
                "application",
                attempt(() ->
                        node.applications().list().stream().map(app -> app.id()).toList()));
    }

    static Object attempt(Action action) {
        try {
            return action.run();
        } catch (Throwable failure) {
            return text(failure);
        }
    }

    // --- durable batches ----------------------------------------------------------------------------------

    private void batch(String id, long size, long pauseMillis) throws Exception {
        var batches = DurableBatches.on(node, "objects");
        var code = batches.freezeCode(jar());
        var texts = batches.freeze("texts-of-" + id, "texts");
        var receipt = batches.submit(
                id,
                new DurableBatch<>(
                                0,
                                size,
                                new Slow(pauseMillis),
                                code,
                                new Batch.Credits(2, 1_000_000, 100_000),
                                "results-" + id)
                        .reading(texts));
        say("created", receipt.created());
        say("definition", receipt.definition());
    }

    private Path jar() throws Exception {
        Path jar = dir.resolve("app.jar");
        var bytes = new ByteArrayOutputStream();
        try (var out = new java.util.zip.ZipOutputStream(bytes);
                var in = Slow.class.getResourceAsStream("Slow.class")) {
            var entry = new java.util.zip.ZipEntry("app/Slow.class");
            entry.setTime(0);
            out.putNextEntry(entry);
            in.transferTo(out);
        }
        return Files.write(jar, bytes.toByteArray());
    }

    private void batchStatus(String id) throws Exception {
        var status = node.jobs().status(id);
        say("state", status == null ? null : status.state());
        say("reason", status == null ? null : status.error());
        var rows = node.<Object, Object>memberMap("results-" + id);
        say("rows", digest(rows.entrySet()));
        say("saved", attempt(() -> DetachedBatches.on(node).durableProgress(id).saved()));
    }

    // --- every kind of operation, from this member, on keys that every member owns ---------------------------

    /**
     * Compares each answer with a model. "tag" keeps the entries of two members apart. An operation that
     * fails may have been applied: its key leaves the model until the next write that is acknowledged.
     */
    private final class Probe {
        private static final int KEYS = 62;
        private static final String ABSENT = "";
        private final String tag;
        private final Map<Integer, String> model = new ConcurrentHashMap<>();

        Probe(String tag) {
            this.tag = tag;
        }

        interface Call {
            /** The previous value for a write that returns one, otherwise {@link #ABSENT}, never read. */
            Object on(int i) throws Exception;
        }

        private String key(int i) {
            return tag + "-" + i;
        }

        /**
         * One write per key, all at once. {@code after}: the value it leaves, from the key and the answer.
         * {@code answers}: the answer is the previous value.
         */
        private void write(String operation, BiFunction<Integer, Object, String> after, boolean answers, Call call) {
            measure(operation, KEYS, true, i -> {
                String before = model.remove(i);
                Object answer = call.on(i);
                model.put(i, after.apply(i, answer));
                return before == null || !answers || Objects.equals(before.equals(ABSENT) ? null : before, answer)
                        ? null
                        : "expected " + before + " got " + answer;
            });
        }

        /** {@code call} returns null when the answer is right. */
        private void measure(String operation, int count, boolean together, Call call) {
            var wrong = new ConcurrentLinkedQueue<String>();
            var refused = new ConcurrentLinkedQueue<String>();
            try (var threads =
                    Executors.newThreadPerTaskExecutor(Thread.ofVirtual().factory())) {
                for (int k = 0; k < count; k++) {
                    int i = k;
                    var done = threads.submit(() -> {
                        try {
                            Object problem = call.on(i);
                            if (problem != null) wrong.add(problem.toString());
                        } catch (Throwable failure) {
                            refused.add(text(failure));
                        }
                    });
                    if (!together) {
                        try {
                            done.get(20, TimeUnit.SECONDS);
                        } catch (java.util.concurrent.TimeoutException late) {
                            refused.add("no answer in 20 s");
                            done.cancel(true);
                        }
                        if (refused.size() >= 2) break;
                    }
                }
            } catch (InterruptedException | java.util.concurrent.ExecutionException stopped) {
                throw new IllegalStateException(stopped);
            }
            say(
                    operation,
                    wrong.isEmpty() && refused.isEmpty()
                            ? "ok"
                            : "of " + count + ": wrong " + wrong.size() + ", refused " + refused.size() + "; "
                                    + (wrong.isEmpty() ? refused : wrong).peek());
        }

        /** Null when the member reads what the model holds, or when the model does not know. */
        private Object read(int i) {
            String value = node.<String, String>memberMap("probe-" + tag).get(key(i));
            return model.containsKey(i) ? same(model.get(i), value == null ? ABSENT : value) : null;
        }

        private Object same(Object expected, Object actual) {
            return Objects.equals(expected, actual) ? null : "expected " + expected + " got " + actual;
        }

        void run() {
            LegioMap<String, String> map = node.memberMap("probe-" + tag);
            var hour = Duration.ofHours(1);
            for (int i = 0; i < KEYS; i++) model.put(i, ABSENT);
            write("map put", (i, was) -> "a" + i, true, i -> map.put(key(i), "a" + i));
            write("map set", (i, none) -> "b" + i, false, i -> {
                map.set(key(i), "b" + i);
                return null;
            });
            measure("map putIfAbsent, absent", KEYS, true, i -> same(null, map.putIfAbsent(key(i) + "-new", "n")));
            write("map put with a time to live", (i, was) -> "c" + i, true, i -> map.put(key(i), "c" + i, hour));
            write(
                    "map putIfAbsent, present",
                    (i, was) -> was == null ? "never" : "" + was,
                    true,
                    i -> map.putIfAbsent(key(i), "never"));
            write("map replace", (i, was) -> was == null ? ABSENT : "d" + i, true, i -> map.replace(key(i), "d" + i));
            write(
                    "map compare and set",
                    (i, done) -> done.equals(true) ? "e" + i : ABSENT,
                    false,
                    i -> map.replace(key(i), "d" + i, "e" + i));
            measure("map get after it", KEYS, true, this::read);
            write("map executeOnKey", (i, was) -> was + "!", true, i -> map.executeOnKey(key(i), new Append()));
            write("map remove", (i, was) -> ABSENT, true, i -> map.remove(key(i)));
            write("map put again", (i, was) -> "f" + i, true, i -> map.put(key(i), "f" + i));
            measure("map get", KEYS, true, this::read);
            measure("map putAll", 1, false, i -> {
                var all = new TreeMap<String, String>();
                for (int k = 0; k < KEYS; k++) all.put("all-" + k, "g" + k);
                map.putAll(all);
                var found = map.getAll(all.keySet());
                all.entrySet().removeAll(found.entrySet());
                return all.isEmpty()
                        ? null
                        : "acknowledged, but " + all.size() + " of " + KEYS + " entries are missing";
            });
            measure(
                    "map query",
                    1,
                    false,
                    i -> same(
                            model.size(),
                            map.keySet((key, value) -> value.startsWith("f")).size()));
            measure("map listener", 1, false, i -> same(KEYS, listen(map)));
            var queue = node.<String>memberQueue("probe-queue-" + tag, 1_000);
            measure("queue offer", KEYS, false, i -> same(true, queue.offer("q" + i)));
            measure("queue poll", KEYS, false, i -> same("q" + i, queue.poll()));
            var topic = node.<String>memberTopic("probe-topic-" + tag, 1_000);
            measure("topic", KEYS, false, i -> {
                topic.publish("m" + i);
                return same(i + 1, topic.read(0, 1_000).messages().size());
            });
            measure(
                    "counter",
                    KEYS,
                    false,
                    i -> same(i + 1L, node.counter("probe-counter-" + tag).incrementAndGet()));
            measure(
                    "set",
                    KEYS,
                    false,
                    i -> same(true, node.memberSet("probe-set-" + tag).add("e" + i)));
            measure(
                    "replicated map",
                    KEYS,
                    false,
                    i -> same(
                            null,
                            node.memberReplicatedMap("probe-replicated-" + tag).put("k" + i, "v")));
            var cp = node.cp();
            measure(
                    "CP atomic long",
                    KEYS,
                    false,
                    i -> same(i + 1L, cp.atomicLong("probe-long-" + tag).incrementAndGet()));
            measure("CP lock", 5, false, i -> {
                boolean granted = cp.lock("probe-lock-" + tag).lock() > 0;
                cp.lock("probe-lock-" + tag).unlock();
                return same(true, granted);
            });
            measure("CP semaphore", 1, false, i -> {
                var semaphore = cp.semaphore("probe-semaphore-" + tag);
                semaphore.init(4);
                semaphore.acquire(3);
                int free = semaphore.availablePermits();
                semaphore.release(3);
                return same(1, free);
            });
            measure(
                    "CP map",
                    KEYS,
                    false,
                    i -> same(null, cp.map("probe-cpmap-" + tag).put("k" + i, "v")));
            measure("task on every member", 1, false, i -> same(node.members().size(), everywhere()));
            measure("job", 1, false, i -> same("SUCCEEDED", job("probe-job-" + tag)));
            measure("file", 1, false, i -> same("" + i, file(i)));
            measure(
                    "cron schedule",
                    1,
                    false,
                    i -> same(true, node.jobs().schedule("probe-cron-" + tag, "0 3 * * *", new Tick())));
            say("acknowledged", list(model));
        }

        /** What this member reads of the entries written by {@link #run}, possibly on another member. */
        void check() {
            LegioMap<String, String> map = node.memberMap("probe-" + tag);
            var found = new ConcurrentHashMap<Integer, String>();
            measure("read", KEYS, true, i -> {
                String value = map.get(key(i));
                found.put(i, value == null ? ABSENT : value);
                return null;
            });
            say("entries", list(found));
            say("counter", attempt(() -> node.counter("probe-counter-" + tag).get()));
            say("set", attempt(() -> node.memberSet("probe-set-" + tag).size()));
            say(
                    "replicated map",
                    attempt(() ->
                            node.memberReplicatedMap("probe-replicated-" + tag).size()));
        }

        private static String list(Map<Integer, String> values) {
            var out = new StringBuilder();
            new TreeMap<>(values)
                    .forEach((key, value) ->
                            out.append(key).append('=').append(value).append(' '));
            return out.toString().strip();
        }

        private int listen(LegioMap<String, String> map) throws InterruptedException {
            var seen = new AtomicInteger();
            try (var registration = map.addEntryListener(event -> seen.incrementAndGet(), true)) {
                for (int i = 0; i < KEYS; i++) map.remove(key(i) + "-new");
                for (int i = 0; i < 100 && seen.get() < KEYS; i++) Thread.sleep(20);
            }
            return seen.get();
        }

        private int everywhere() throws Exception {
            var members = new TreeSet<String>();
            for (var answer : node.executor().broadcast(new Tick()).values())
                members.add(answer.get(20, TimeUnit.SECONDS));
            return members.size();
        }

        private String job(String id) throws Exception {
            node.jobs().submit(id, new Tick());
            for (int i = 0; i < 500 && !node.jobs().status(id).state().terminal(); i++) Thread.sleep(20);
            return node.jobs().status(id).state().toString();
        }

        private String file(int i) throws Exception {
            Path path = LegioFiles.fileSystem(node).getPath("/" + tag + "/" + i + ".txt");
            Files.writeString(path, "" + i);
            return Files.readString(path);
        }
    }

    static final class Append implements EntryProcessor<String, String, String> {
        @Override
        public String process(Entry<String, String> entry) {
            String before = entry.value();
            entry.setValue(before + "!");
            return before;
        }
    }
}
