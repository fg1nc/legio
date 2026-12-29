package io.fginc.legio.stress;

import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.EnumMap;
import java.util.List;
import java.util.Map;
import java.util.SplittableRandom;
import java.util.concurrent.CompletableFuture;
import java.util.function.Supplier;

/**
 * The operations of the load, as an application calls the HTTP API, drawn at random by weight. A
 * success is the status the API documents for the operation; an absent key read is a success.
 */
final class Workload {
    enum Op {
        PUT("map.put", 25),
        GET("map.get", 30),
        SET("map.set", 8),
        PUT_ALL("map.putAll", 4),
        QUERY("map.query", 2),
        QUEUE("flux.queue", 10),
        TOPIC("flux.topic", 12),
        DATASET("dataset.count", 1),
        FILE("file.rw", 2);

        final String id;
        final int weight;

        Op(String id, int weight) {
            this.id = id;
            this.weight = weight;
        }

        static Op of(String id) {
            for (Op op : values()) if (op.id.equals(id)) return op;
            throw new IllegalArgumentException("Unknown operation " + id);
        }
    }

    static final String LOAD_MAP = "stress-load";
    static final String SMALL_MAP = "stress-small";
    static final int PUT_ALL_SIZE = 16;
    static final int SMALL_ENTRIES = 1000;

    private final Api api;
    private final Supplier<List<Node>> nodes;
    private final int keys;
    private final byte[] value;
    private final byte[] file;
    private final Op[] table;

    Workload(Api api, Supplier<List<Node>> nodes, int keys, int valueBytes, int fileBytes, Map<Op, Integer> mix) {
        this.api = api;
        this.nodes = nodes;
        this.keys = keys;
        this.value = filler(valueBytes);
        this.file = filler(fileBytes);
        var table = new ArrayList<Op>();
        mix.forEach((op, weight) -> {
            for (int i = 0; i < weight; i++) table.add(op);
        });
        if (table.isEmpty()) throw new IllegalArgumentException("Empty operation mix");
        this.table = table.toArray(Op[]::new);
    }

    /** {@code put=25,get=30,…}; the operations not named keep their default weight. */
    static Map<Op, Integer> mix(List<String> parts) {
        var mix = new EnumMap<Op, Integer>(Op.class);
        for (Op op : Op.values()) mix.put(op, op.weight);
        for (String part : parts) {
            String[] kv = part.split("=", 2);
            int weight = Integer.parseInt(kv[1]);
            if (weight < 0) throw new IllegalArgumentException("Negative weight " + part);
            mix.put(Op.of(kv[0]), weight);
        }
        return mix;
    }

    private static byte[] filler(int bytes) {
        byte[] out = new byte[bytes];
        Arrays.fill(out, (byte) 'x');
        return out;
    }

    static String encode(String segment) {
        return URLEncoder.encode(segment, StandardCharsets.UTF_8).replace("+", "%20");
    }

    Op draw(SplittableRandom random) {
        return table[random.nextInt(table.length)];
    }

    private String url(SplittableRandom random) {
        var list = nodes.get();
        return list.get(random.nextInt(list.size())).url();
    }

    /** Small map of the dataset jobs, written once before the load. */
    void prepare() throws InterruptedException {
        String base = nodes.get().getFirst().url();
        for (int i = 0; i < SMALL_ENTRIES; i++) {
            var reply = api.send("PUT", base + "/maps/" + SMALL_MAP + "/s" + i, ("v" + i).getBytes(), null);
            if (reply.status() / 100 != 2)
                throw new IllegalStateException("Cannot prepare " + SMALL_MAP + ": " + reply);
        }
    }

    /** Runs one operation and says whether it succeeded. */
    boolean run(Op op, int worker, long n, SplittableRandom random) throws InterruptedException {
        String base = url(random);
        String key = "k" + random.nextInt(keys);
        return switch (op) {
            case PUT ->
                api.send("PUT", base + "/maps/" + LOAD_MAP + "/" + key, value, null)
                                        .status()
                                / 100
                        == 2;
            case GET -> {
                int status = api.get(base + "/maps/" + LOAD_MAP + "/" + key).status();
                yield status == 200 || status == 404;
            }
            case SET -> {
                // 200 with the previous value, 201 for a new key.
                int status = api.send("PUT", base + "/v1/maps/" + LOAD_MAP + "/entries/" + key, value, null)
                        .status();
                yield status == 200 || status == 201;
            }
            case PUT_ALL -> {
                // The HTTP API has no batch write: a batch is PUT_ALL_SIZE writes in flight at once.
                var batch = new ArrayList<CompletableFuture<Api.Reply>>();
                for (int i = 0; i < PUT_ALL_SIZE; i++)
                    batch.add(api.sendAsync("PUT", base + "/maps/" + LOAD_MAP + "/k" + random.nextInt(keys), value));
                boolean ok = true;
                for (var reply : batch) ok &= reply.join().status() / 100 == 2;
                yield ok;
            }
            case QUERY -> {
                String where = encode("__key='" + key + "'");
                yield api.get(base + "/map-ops/" + LOAD_MAP + "/query?where=" + where + "&aggregate=count")
                                .status()
                        == 200;
            }
            case QUEUE -> {
                String queue = base + "/structures/queue/stress-queue-" + (worker % 4);
                boolean offered =
                        api.send("POST", queue + "/offer", value, null).status() == 200;
                int polled = api.send("POST", queue + "/poll", null, null).status();
                yield offered && (polled == 200 || polled == 204);
            }
            case TOPIC ->
                api.send("POST", base + "/structures/topic/stress-topic/publish", value, null)
                                .status()
                        == 200;
            case DATASET ->
                api.send("POST", base + "/api/datasets/run?map=" + SMALL_MAP + "&action=count", null, null)
                                .status()
                        == 200;
            case FILE -> {
                String path = encode("/w" + worker + "/f" + n);
                String query = "?tree=stress&path=" + path;
                boolean written = api.send("PUT", base + "/file-ops/upload" + query, file, null)
                                .status()
                        == 200;
                var read = written ? api.get(base + "/api/files/stress/download?path=" + path) : null;
                boolean removed = api.send("DELETE", base + "/file-ops/rm" + query, null, null)
                                .status()
                        == 200;
                yield written && read.status() == 200 && read.body().length() == file.length && removed;
            }
        };
    }
}
