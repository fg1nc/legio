package io.fginc.legio.benchmark;

import io.fginc.legio.LegioConfig;
import io.fginc.legio.LegioMap;
import io.fginc.legio.LegioNode;
import io.fginc.legio.MapConfig;
import io.fginc.legio.ReliableTopic;
import java.time.Duration;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.BlockingQueue;
import java.util.function.LongSupplier;
import java.util.stream.IntStream;

/** Legio with its default settings, except for the addresses. */
final class LegioGrid implements Grid {
    private final LegioNode node;

    LegioGrid(String cluster, int firstPort, int index, boolean data, int backups) {
        node = LegioNode.start(LegioConfig.builder()
                .clusterName(cluster)
                .persistIdentity(false)
                .banner(false)
                .multicast(false)
                .bindAddress("127.0.0.1")
                .publicAddress("127.0.0.1")
                .port(firstPort + index)
                .portAutoIncrement(false)
                .seeds(IntStream.range(0, MEMBERS)
                        .mapToObj(i -> "127.0.0.1:" + (firstPort + i))
                        .toArray(String[]::new))
                .backupCount(backups)
                .liteMember(!data)
                .javaSerializationAllow("io.fginc.legio.benchmark.*")
                .map(BOUNDED, MapConfig.builder().maxSize(BOUNDED_PER_MEMBER).build())
                .build());
    }

    @Override
    public boolean ready(int members) {
        return node.members().size() == members && node.isReady();
    }

    @Override
    public Cache cache(String name) {
        LegioMap<String, byte[]> map = node.memberMap(name);
        return new Cache() {
            @Override
            public byte[] get(String key) {
                return map.get(key);
            }

            @Override
            public void set(String key, byte[] value) {
                map.set(key, value);
            }

            @Override
            public void set(String key, byte[] value, Duration ttl) {
                map.set(key, value, ttl);
            }

            @Override
            public byte[] put(String key, byte[] value) {
                return map.put(key, value);
            }

            @Override
            public long increment(String key) {
                return map.executeOnKey(key, new Increment());
            }

            @Override
            public int size() {
                return map.size();
            }
        };
    }

    @Override
    public BlockingQueue<byte[]> queue() {
        return node.memberQueue(QUEUE, QUEUE_CAPACITY);
    }

    @Override
    public Journal journal() {
        ReliableTopic<byte[]> topic = node.memberTopic(JOURNAL, JOURNAL_CAPACITY);
        return new Journal() {
            @Override
            public void append(byte[] message) {
                topic.publish(message);
            }

            @Override
            public int read(long sequence, int max) {
                return topic.read(sequence, max).messages().size();
            }
        };
    }

    @Override
    public Map<String, byte[]> replicatedMap() {
        return node.memberReplicatedMap("replicated");
    }

    @Override
    public Set<String> set() {
        return node.memberSet("set");
    }

    @Override
    public LongSupplier counter() {
        var counter = node.counter("counter");
        return counter::incrementAndGet;
    }

    @Override
    public void close() {
        node.close();
    }

    static final class Increment implements io.fginc.legio.EntryProcessor<String, byte[], Long> {
        private static final long serialVersionUID = 1;

        @Override
        public Long process(Entry<String, byte[]> entry) {
            long next = Counter.read(entry.value()) + 1;
            entry.setValue(Counter.with(entry.value(), next));
            return next;
        }
    }
}
