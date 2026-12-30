package io.fginc.legio.benchmark;

import com.hazelcast.config.Config;
import com.hazelcast.config.EvictionPolicy;
import com.hazelcast.config.MapConfig;
import com.hazelcast.config.MaxSizePolicy;
import com.hazelcast.config.QueueConfig;
import com.hazelcast.config.RingbufferConfig;
import com.hazelcast.core.Hazelcast;
import com.hazelcast.core.HazelcastInstance;
import com.hazelcast.map.EntryProcessor;
import com.hazelcast.map.IMap;
import com.hazelcast.ringbuffer.Ringbuffer;
import java.time.Duration;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.function.LongSupplier;

/**
 * Hazelcast Community Edition with its default settings, except for the addresses, the usage report
 * it sends to its editor (off) and the two serialization settings its performance guide advises for
 * byte arrays.
 */
final class HazelcastGrid implements Grid {
    private final HazelcastInstance node;

    HazelcastGrid(String cluster, int firstPort, int index, boolean data, int backups) {
        Config config = new Config();
        config.setClusterName(cluster);
        config.setLiteMember(!data);
        config.setProperty("hazelcast.phone.home.enabled", "false");
        config.setProperty("hazelcast.logging.type", "jdk");
        config.setProperty("hazelcast.socket.bind.any", "false");
        config.getSerializationConfig().setUseNativeByteOrder(true).setAllowUnsafe(true);
        var network = config.getNetworkConfig();
        network.setPort(firstPort + index).setPortAutoIncrement(false).setPublicAddress("127.0.0.1");
        network.getInterfaces().setEnabled(true).addInterface("127.0.0.1");
        var join = network.getJoin();
        join.getAutoDetectionConfig().setEnabled(false);
        join.getMulticastConfig().setEnabled(false);
        join.getTcpIpConfig().setEnabled(true);
        for (int i = 0; i < MEMBERS; i++) {
            join.getTcpIpConfig().addMember("127.0.0.1:" + (firstPort + i));
        }
        config.addMapConfig(new MapConfig("default").setBackupCount(backups));
        MapConfig bounded = new MapConfig(BOUNDED).setBackupCount(backups);
        bounded.getEvictionConfig()
                .setEvictionPolicy(EvictionPolicy.LRU)
                .setMaxSizePolicy(MaxSizePolicy.PER_NODE)
                .setSize(BOUNDED_PER_MEMBER);
        config.addMapConfig(bounded);
        config.addQueueConfig(new QueueConfig(QUEUE).setMaxSize(QUEUE_CAPACITY));
        config.addRingBufferConfig(new RingbufferConfig(JOURNAL).setCapacity(JOURNAL_CAPACITY));
        node = Hazelcast.newHazelcastInstance(config);
    }

    @Override
    public boolean ready(int members) {
        return node.getCluster().getMembers().size() == members
                && node.getPartitionService().isClusterSafe();
    }

    @Override
    public Cache cache(String name) {
        IMap<String, byte[]> map = node.getMap(name);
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
                map.set(key, value, ttl.toMillis(), TimeUnit.MILLISECONDS);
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
        return node.getQueue(QUEUE);
    }

    @Override
    public Journal journal() {
        Ringbuffer<byte[]> buffer = node.getRingbuffer(JOURNAL);
        return new Journal() {
            @Override
            public void append(byte[] message) {
                buffer.add(message);
            }

            @Override
            public int read(long sequence, int max) {
                return buffer.readManyAsync(sequence, 1, max, null)
                        .toCompletableFuture()
                        .join()
                        .readCount();
            }
        };
    }

    @Override
    public Map<String, byte[]> replicatedMap() {
        return node.getReplicatedMap("replicated");
    }

    @Override
    public Set<String> set() {
        return node.getSet("set");
    }

    @Override
    public LongSupplier counter() {
        var counter = node.getPNCounter("counter");
        return counter::incrementAndGet;
    }

    @Override
    public void close() {
        node.shutdown();
    }

    static final class Increment implements EntryProcessor<String, byte[], Long> {
        private static final long serialVersionUID = 1;

        @Override
        public Long process(Map.Entry<String, byte[]> entry) {
            long next = Counter.read(entry.getValue()) + 1;
            entry.setValue(Counter.with(entry.getValue(), next));
            return next;
        }
    }
}
