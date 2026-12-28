package io.fginc.legio.bench;

import io.fginc.legio.*;
import io.fginc.legio.files.api.LegioFiles;
import io.fginc.legio.spi.*;
import java.io.*;
import java.net.ServerSocket;
import java.util.*;
import java.util.concurrent.TimeUnit;
import org.openjdk.jmh.annotations.*;

@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.MICROSECONDS)
public class Operations {
    @State(Scope.Benchmark)
    public static class Cluster {
        private final List<LegioNode> members = new ArrayList<>();
        LegioNode first;

        void start(int count) throws Exception {
            String name = UUID.randomUUID().toString();
            for (int i = 0; i < count; i++) {
                int port;
                try (var socket = new ServerSocket(0)) {
                    port = socket.getLocalPort();
                }
                var config = LegioConfig.builder()
                        .service(io.fginc.legio.dataset.api.Datasets.SERVICE)
                        .service(io.fginc.legio.files.api.LegioFiles.SERVICE)
                        .clusterName(name)
                        .persistIdentity(false)
                        .banner(false)
                        .multicast(false)
                        .bindAddress("127.0.0.1")
                        .publicAddress("127.0.0.1")
                        .port(port)
                        .registerType(Compact.class, 100)
                        .typeSerializer(new CustomCodec());
                if (first != null)
                    config.seeds("127.0.0.1:" + first.localMember().port());
                members.add(LegioNode.start(config.build()));
                first = members.getFirst();
            }
            long start = System.nanoTime();
            while (members.stream().anyMatch(m -> m.members().size() != count || !m.isReady())) {
                if (System.nanoTime() - start > TimeUnit.SECONDS.toNanos(30))
                    throw new IllegalStateException("Cluster not ready");
                Thread.sleep(25);
            }
        }

        @TearDown
        public void stop() {
            members.reversed().forEach(LegioNode::close);
        }
    }

    @State(Scope.Benchmark)
    public static class Maps extends Cluster {
        @Param({"1", "3"})
        public int nodes;

        @Param({"100", "10000", "1000000"})
        public int bytes;

        LegioMap<Integer, byte[]> map;
        byte[] value;
        int index;

        @Setup
        public void setup() throws Exception {
            start(nodes);
            map = first.memberMap("data");
            value = new byte[bytes];
            for (int i = 0; i < 16; i++) map.set(i, value);
        }

        int key() {
            return index++ & 15;
        }
    }

    @Benchmark
    public byte[] get(Maps m) {
        return m.map.get(m.key());
    }

    @Benchmark
    public byte[] put(Maps m) {
        return m.map.put(m.key(), m.value);
    }

    @Benchmark
    public void set(Maps m) {
        m.map.set(m.key(), m.value);
    }

    @Benchmark
    public byte[] merge(Maps m) {
        return m.map.merge(m.key(), m.value, (a, b) -> b);
    }

    public record Compact(int number) {}

    public record Custom(int number) {}

    public record Standard(int number) implements Serializable {}

    private static final class CustomCodec implements TypeSerializer<Custom> {
        public int typeId() {
            return 101;
        }

        public Class<Custom> type() {
            return Custom.class;
        }

        public void write(Custom v, ValueWriter out) {
            out.writeInt(v.number());
        }

        public Custom read(ValueReader in) {
            return new Custom(in.readInt());
        }
    }

    @State(Scope.Benchmark)
    public static class Values extends Cluster {
        @Param({"compact", "custom", "java"})
        public String format;

        LegioMap<String, Object> map;
        Object value;

        @Setup
        public void setup() throws Exception {
            start(1);
            map = first.memberMap("values");
            value = switch (format) {
                case "compact" -> new Compact(42);
                case "custom" -> new Custom(42);
                default -> new Standard(42);
            };
        }
    }

    @Benchmark
    public Object roundTrip(Values s) {
        s.map.set("k", s.value);
        return s.map.get("k");
    }

    @State(Scope.Benchmark)
    public static class FileData extends Cluster {
        LegioFiles files;
        byte[] data = new byte[100_000_000];

        @Setup
        public void setup() throws Exception {
            start(1);
            files = LegioFiles.on(first, "docs");
            files.write("file", new ByteArrayInputStream(data));
        }
    }

    @Benchmark
    public void write(FileData s) throws IOException {
        s.files.write("file", new ByteArrayInputStream(s.data));
    }

    @Benchmark
    public long read(FileData s) throws IOException {
        try (var stream = s.files.newInputStream("file")) {
            return stream.transferTo(OutputStream.nullOutputStream());
        }
    }

    @State(Scope.Benchmark)
    public static class Scores extends Cluster {
        @Setup
        public void setup() throws Exception {
            start(1);
            LegioMap<Integer, Integer> map = first.memberMap("scores");
            for (int i = 0; i < 1_000_000; i++) map.set(i, 1);
        }
    }

    @Benchmark
    public long aggregate(Scores s) {
        PartitionMapper<Integer, Integer, Long> sum =
                entries -> entries.mapToLong(Map.Entry::getValue).sum();
        return s.first.executor().aggregate("scores", sum, Long::sum).join();
    }
}
