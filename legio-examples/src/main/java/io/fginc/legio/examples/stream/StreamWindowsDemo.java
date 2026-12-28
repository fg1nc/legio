package io.fginc.legio.examples.stream;

import io.fginc.legio.LegioMap;
import io.fginc.legio.LegioNode;
import io.fginc.legio.TaskContext;
import io.fginc.legio.examples.DemoCluster;
import io.fginc.legio.examples.DemoOutput;
import io.fginc.legio.examples.Demos;
import io.fginc.legio.examples.Expect;
import io.fginc.legio.stream.api.StreamAggregator;
import io.fginc.legio.stream.api.StreamJob;
import io.fginc.legio.stream.api.StreamSink;
import io.fginc.legio.stream.api.StreamSource;
import io.fginc.legio.stream.api.StreamStats;
import io.fginc.legio.stream.api.Streams;
import io.fginc.legio.stream.api.WatermarkStrategy;
import io.fginc.legio.stream.api.WindowResult;
import io.fginc.legio.stream.api.Windows;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.io.Serializable;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

/**
 * Streams: clicks read without end from three web servers, counted per page and per minute of
 * event time by subtasks spread over the members. Each server's clicks come a little out of order;
 * the watermark waits 5 s for them. A few clicks come far too late: they go to their own sink and
 * are counted, the windows having fired long before.
 *
 * <p>What you should see: the plan of the stream, its subtasks on the three members, the counts per
 * page and minute (each the exact number of clicks of that minute), sessions of users cut by 30 s
 * of silence, and the late clicks set aside.
 *
 * <p>Run it: {@code ./gradlew demo -Pdemo=stream-windows}.
 */
public final class StreamWindowsDemo {

    private static final List<String> PAGES = List.of("/home", "/cart", "/search");
    private static final int SERVERS = 3;
    private static final int CLICKS = 600;
    private static final int LATE = 2;

    /** One click on a page, at {@code time} in milliseconds of event time. */
    record Click(String user, String page, long time) implements Serializable {}

    private StreamWindowsDemo() {}

    public static void main(String[] args) throws Exception {
        Demos.main("stream-windows");
    }

    public static void run(DemoOutput out) throws Exception {
        try (DemoCluster cluster = DemoCluster.withSlots(3)) {
            LegioNode a = cluster.start(0);
            LegioNode b = cluster.start(1);
            LegioNode c = cluster.start(2);
            cluster.awaitMembers(3, a, b, c);

            ClickSource clicks = new ClickSource();
            WatermarkStrategy<Click> watermarks = WatermarkStrategy.<Click>eventTime(Click::time, Duration.ofSeconds(5))
                    .withIdleTimeout(Duration.ofSeconds(1));

            out.step("explain: one operator per keyBy, the steps before it chained in the source's subtasks");
            var perMinute = Streams.on(a)
                    .from(clicks, watermarks)
                    .filter(click -> !click.user().startsWith("bot"))
                    .keyBy(Click::page)
                    .window(Windows.tumbling(Duration.ofMinutes(1)))
                    .lateTo(new MapSink<>("late-clicks"))
                    .aggregate(StreamAggregator.<Click>count())
                    .to(new MapSink<>("clicks-per-minute"));
            perMinute.explain().lines().forEach(line -> out.println("  " + line));

            out.step("start: " + SERVERS + " servers x " + CLICKS + " clicks over 6 minutes of event time");
            long start = System.nanoTime();
            StreamJob job = perMinute.start("clicks-per-page");
            StreamJob.Status status = job.awaitTermination(Duration.ofMinutes(1));
            long ms = (System.nanoTime() - start) / 1_000_000;
            out.printf("  job %s %s in %d ms", job.name(), status, ms);
            Expect.that(status == StreamJob.Status.FINISHED, "the job read every split to its end");

            out.step("counts per page and minute, written by the sink once each window fired");
            Map<String, Long> counted = new TreeMap<>(a.<String, Long>memberMap("clicks-per-minute"));
            counted.forEach((window, n) -> out.printf("  %-18s %4d", window, n));
            // A click is late only once every input's watermark passed it: the late clicks of a server
            // whose neighbours read slowly still find their window open, and count in it.
            Map<String, Long> late = a.<String, Long>memberMap("late-clicks");
            Expect.that(counted.equals(expectedPerMinute(late.keySet())), "each window holds exactly its clicks");

            out.step("late clicks: too late for windows that fired, set aside and counted");
            StreamStats stats = stats(a, b, c);
            out.printf(
                    "  %d of %d late clicks set aside in their sink, %d counted late by the members",
                    late.size(), SERVERS * LATE, stats.lateElements());
            Expect.that(late.size() > 0, "late clicks were set aside");
            Expect.that(stats.lateElements() == late.size(), "every click set aside was counted late");

            out.step("sessions: each user's clicks cut by 30 s without a click");
            StreamJob sessions = Streams.on(a)
                    .from(clicks, watermarks)
                    .keyBy(Click::user)
                    .window(Windows.session(Duration.ofSeconds(30)))
                    .aggregate(StreamAggregator.<Click>count())
                    .to(new MapSink<>("sessions"))
                    .start("sessions", 2);
            Expect.that(
                    sessions.awaitTermination(Duration.ofMinutes(1)) == StreamJob.Status.FINISHED, "sessions ended");
            Map<String, Long> perSession = new TreeMap<>(a.<String, Long>memberMap("sessions"));
            long users = perSession.keySet().stream()
                    .map(k -> k.split("@")[0])
                    .distinct()
                    .count();
            long dropped = stats(a, b, c).lateElements() - stats.lateElements();
            out.printf(
                    "  %d sessions of %d users, e.g. %s; %d late clicks dropped",
                    perSession.size(), users, first(perSession), dropped);
            Expect.that(
                    perSession.values().stream().mapToLong(Long::longValue).sum()
                            == (long) SERVERS * (CLICKS + LATE) - dropped,
                    "every click in one session, but the late ones dropped");
            Expect.that(Streams.on(a).jobs().size() == 2, "both jobs listed from any member");
        }
    }

    private static String first(Map<String, Long> map) {
        Map.Entry<String, Long> e =
                map.entrySet().stream().max(Map.Entry.comparingByValue()).orElseThrow();
        return e.getKey() + " = " + e.getValue() + " clicks";
    }

    /** Click {@code k} of server {@code s}: a page and a user of the server, at about {@code k} x 600 ms. */
    static Click click(int s, int k) {
        if (k >= CLICKS) {
            return new Click("user-" + s + "-late", PAGES.get(k % PAGES.size()), 5_000 + k);
        }
        long jitter = (k * 7919L + s * 104729L) % 2_000;
        String user = k % 50 == 0 ? "bot-" + s : "user-" + s + "-" + (k * 31 % 7);
        return new Click(user, PAGES.get((k + s) % PAGES.size()), k * 600L + jitter);
    }

    private static StreamStats stats(LegioNode... members) {
        StreamStats sum = Streams.on(members[0]).localStats();
        for (int i = 1; i < members.length; i++) {
            sum = sum.plus(Streams.on(members[i]).localStats());
        }
        return sum;
    }

    /**
     * The count of every window: each click but the bots', and the late clicks counted in their
     * window unless they were set aside ({@code setAside} holds their sink keys, {@code user@time}).
     */
    private static Map<String, Long> expectedPerMinute(java.util.Set<String> setAside) {
        Map<String, Long> expected = new TreeMap<>();
        for (int s = 0; s < SERVERS; s++) {
            for (int k = 0; k < CLICKS + LATE; k++) {
                Click click = click(s, k);
                boolean dropped = k >= CLICKS && setAside.contains(click.user() + "@" + click.time());
                if (!click.user().startsWith("bot") && !dropped) {
                    expected.merge(click.page() + " @" + click.time() / 60_000 + "min", 1L, Long::sum);
                }
            }
        }
        return expected;
    }

    /** The clicks of {@link #SERVERS} servers, one split each, 20 clicks per poll; the position is the next index. */
    static final class ClickSource implements StreamSource<Click, ClickSource.Server> {
        private static final long serialVersionUID = 1L;

        record Server(String id, int index) implements Split {}

        @Override
        public List<Server> splits(TaskContext task) {
            List<Server> servers = new ArrayList<>();
            for (int s = 0; s < SERVERS; s++) {
                servers.add(new Server("server-" + s, s));
            }
            return servers;
        }

        @Override
        public Reader<Click> open(Server split, byte[] position, TaskContext task) {
            int from = position == null ? 0 : ByteBuffer.wrap(position).getInt();
            return new Reader<>() {
                private int next = from;

                @Override
                public boolean poll(Duration maxWait, Emitter<Click> out) {
                    int end = Math.min(CLICKS + LATE, next + 20);
                    for (; next < end; next++) {
                        out.emit(click(split.index(), next));
                    }
                    return next < CLICKS + LATE;
                }

                @Override
                public byte[] position() {
                    return ByteBuffer.allocate(4).putInt(next).array();
                }
            };
        }

        @Override
        public String describe() {
            return SERVERS + " web servers";
        }
    }

    /**
     * Writes window results to a map, {@code page @minute} → count (sessions: {@code user@start}),
     * and late clicks under their own key. {@code prepare} returns the results themselves, so that
     * {@code commit} works from them alone, on any member; putting them twice changes nothing.
     */
    static final class MapSink<T> implements StreamSink<T> {
        private static final long serialVersionUID = 1L;

        private final String map;

        MapSink(String map) {
            this.map = map;
        }

        @Override
        public Writer<T> open(int subtask, int parallelism, TaskContext task) {
            LegioMap<String, Long> target = task.map(map);
            return new Writer<>() {
                private final HashMap<String, Long> pending = new HashMap<>();

                @Override
                public void write(T element) {
                    if (element instanceof WindowResult<?, ?> r && r.key() instanceof String key) {
                        String name =
                                key.startsWith("/") ? key + " @" + r.start() / 60_000 + "min" : key + "@" + r.start();
                        pending.put(name, (Long) r.value());
                    } else if (element instanceof Click click) {
                        pending.put(click.user() + "@" + click.time(), click.time());
                    }
                }

                @Override
                public byte[] prepare(long checkpoint) {
                    byte[] bytes = serialize(new HashMap<>(pending));
                    pending.clear();
                    return bytes;
                }

                @Override
                public void commit(long checkpoint, byte[] prepared) {
                    Map<String, Long> results = deserialize(prepared);
                    if (!results.isEmpty()) {
                        target.putAll(results);
                    }
                }
            };
        }

        @Override
        public String describe() {
            return "map '" + map + "'";
        }
    }

    private static byte[] serialize(HashMap<String, Long> results) {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        try (ObjectOutputStream out = new ObjectOutputStream(bytes)) {
            out.writeObject(results);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        return bytes.toByteArray();
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Long> deserialize(byte[] bytes) {
        try (ObjectInputStream in = new ObjectInputStream(new ByteArrayInputStream(bytes))) {
            return (Map<String, Long>) in.readObject();
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        } catch (ClassNotFoundException e) {
            throw new IllegalStateException(e);
        }
    }
}
