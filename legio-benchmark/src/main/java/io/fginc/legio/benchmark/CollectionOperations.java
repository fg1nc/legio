package io.fginc.legio.benchmark;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import org.openjdk.jmh.annotations.*;

/**
 * Queues and journals, which one member owns and another backs up, from a member that holds no data.
 * One caller at a time for the latency, {@link Data#CALLERS} callers for the throughput.
 */
@Fork(1)
@Warmup(iterations = 5, time = 2)
@Measurement(iterations = 5, time = 2)
public class CollectionOperations {
    private static final int BYTES = 100;

    @State(Scope.Benchmark)
    public static class Running {
        @Param({"LEGIO", "HAZELCAST"})
        public Product product;

        private Cluster cluster;
        final byte[] value = Data.value(BYTES);
        BlockingQueue<byte[]> queue;
        Grid.Journal journal;

        @Setup
        public void start() throws IOException {
            cluster = new Cluster(product);
            queue = cluster.grid.queue();
            journal = cluster.grid.journal();
            for (int i = 0; i < Grid.JOURNAL_CAPACITY; i++) {
                journal.append(value);
            }
        }

        @TearDown
        public void stop() {
            cluster.close();
        }
    }

    @State(Scope.Benchmark)
    public static class Backlog {
        /** Elements that wait in the queue during the measure. */
        @Param({"0", "1000"})
        public int waiting;

        @Setup
        public void fill(Running r) {
            for (int i = 0; i < waiting; i++) {
                r.queue.add(r.value);
            }
        }
    }

    /** Elements that move together, in a queue that is empty before each addition and after each removal. */
    @State(Scope.Benchmark)
    public static class Batch {
        @Param({"10", "100", "1000"})
        public int size;

        List<byte[]> values;

        @Setup
        public void fill(Running r) {
            values = Collections.nCopies(size, r.value);
        }
    }

    @State(Scope.Benchmark)
    public static class Emptied {
        @TearDown(Level.Invocation)
        public void empty(Running r) {
            r.queue.clear();
        }
    }

    @State(Scope.Benchmark)
    public static class Filled {
        @Setup(Level.Invocation)
        public void fill(Running r, Batch batch) {
            if (!r.queue.addAll(batch.values)) throw new IllegalStateException("nothing added");
        }
    }

    @Benchmark
    @BenchmarkMode(Mode.SampleTime)
    @OutputTimeUnit(TimeUnit.MICROSECONDS)
    public boolean queueAddAll(Running r, Batch batch, Emptied after) {
        return r.queue.addAll(batch.values);
    }

    @Benchmark
    @BenchmarkMode(Mode.SampleTime)
    @OutputTimeUnit(TimeUnit.MICROSECONDS)
    public List<byte[]> queueDrainTo(Running r, Batch batch, Filled before) {
        List<byte[]> taken = new ArrayList<>(batch.size);
        if (r.queue.drainTo(taken) != batch.size) throw new IllegalStateException("missing elements: " + taken.size());
        return taken;
    }

    /** One element added, then one taken. */
    @Benchmark
    @BenchmarkMode(Mode.SampleTime)
    @OutputTimeUnit(TimeUnit.MICROSECONDS)
    public byte[] queueOfferPoll(Running r, Backlog backlog) {
        if (!r.queue.offer(r.value)) throw new IllegalStateException("full queue");
        return r.queue.poll();
    }

    @Benchmark
    @BenchmarkMode(Mode.Throughput)
    @OutputTimeUnit(TimeUnit.MILLISECONDS)
    @Threads(Data.CALLERS)
    public byte[] concurrentQueueOfferPoll(Running r, Backlog backlog) {
        if (!r.queue.offer(r.value)) throw new IllegalStateException("full queue");
        return r.queue.poll();
    }

    /** A message added to a full journal, which drops its oldest one. */
    @Benchmark
    @BenchmarkMode(Mode.SampleTime)
    @OutputTimeUnit(TimeUnit.MICROSECONDS)
    public void journalAppend(Running r) {
        r.journal.append(r.value);
    }

    @Benchmark
    @BenchmarkMode(Mode.Throughput)
    @OutputTimeUnit(TimeUnit.MILLISECONDS)
    @Threads(Data.CALLERS)
    public void concurrentJournalAppend(Running r) {
        r.journal.append(r.value);
    }

    /** A hundred messages in one call. */
    @Benchmark
    @BenchmarkMode(Mode.SampleTime)
    @OutputTimeUnit(TimeUnit.MICROSECONDS)
    public int journalRead(Running r) {
        int read = r.journal.read(ThreadLocalRandom.current().nextInt(Grid.JOURNAL_CAPACITY - 100), 100);
        if (read != 100) throw new IllegalStateException("missing messages: " + read);
        return read;
    }
}
