package io.fginc.legio.benchmark;

import java.time.Duration;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.BlockingQueue;
import java.util.function.LongSupplier;

/**
 * What both products offer, through their native API. One implementation per product, with the same
 * guarantees for the maps, the queues and the journals: a read served by the owner, a write confirmed
 * once its single backup has it.
 */
public interface Grid extends AutoCloseable {
    /** Data members of the cluster, each in its own JVM. */
    int MEMBERS = 3;

    /** Entries the map {@link #BOUNDED} keeps on each member before evicting the least recently used. */
    int BOUNDED_PER_MEMBER = 20_000;

    String BOUNDED = "bounded";

    String QUEUE = "queue";

    int QUEUE_CAPACITY = 10_000;

    String JOURNAL = "journal";

    /** Messages the journal {@link #JOURNAL} keeps before dropping the oldest. */
    int JOURNAL_CAPACITY = 1_000;

    /**
     * Starts one member; ports are {@code firstPort} and the following ones, on 127.0.0.1.
     *
     * @param backups copies of each map entry besides the owner's
     */
    static Grid start(Product product, String cluster, int firstPort, int index, boolean data, int backups) {
        return switch (product) {
            case LEGIO -> new LegioGrid(cluster, firstPort, index, data, backups);
            case HAZELCAST -> new HazelcastGrid(cluster, firstPort, index, data, backups);
            case CAFFEINE -> throw new IllegalArgumentException("Caffeine has no cluster");
        };
    }

    /** Whether this member sees {@code members} members and every partition has its owner and backup. */
    boolean ready(int members);

    Cache cache(String name);

    /** The queue {@link #QUEUE}, first in, first out. */
    BlockingQueue<byte[]> queue();

    /** The journal {@link #JOURNAL}. */
    Journal journal();

    /** A map every data member holds in full; its writes travel after they return. */
    Map<String, byte[]> replicatedMap();

    Set<String> set();

    /** Adds one to a counter whose members agree after a while, and returns what this member knows. */
    LongSupplier counter();

    @Override
    void close();

    /** One map of byte arrays. */
    interface Cache {
        byte[] get(String key);

        void set(String key, byte[] value);

        void set(String key, byte[] value, Duration ttl);

        byte[] put(String key, byte[] value);

        /** Adds one to the counter in the first eight bytes of the value, on the member that owns it. */
        long increment(String key);

        int size();
    }

    /** A bounded list of messages, each with its sequence number, from 0. */
    interface Journal {
        void append(byte[] message);

        /** Reads up to {@code max} messages from {@code sequence} on, and returns how many came. */
        int read(long sequence, int max);
    }
}
