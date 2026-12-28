package io.fginc.legio.dataset;

import io.fginc.legio.api.Consistency;
import io.fginc.legio.api.LegioException;
import io.fginc.legio.dataset.api.Record;
import io.fginc.legio.dataset.api.RecordSink;
import io.fginc.legio.dataset.api.Records;
import io.fginc.legio.engine.Codec;
import io.fginc.legio.engine.EngineHost.Maps;
import io.fginc.legio.spi.Serializer;
import java.io.ByteArrayOutputStream;
import java.io.DataInput;
import java.io.DataOutput;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.List;

/**
 * The parts of the results of dataset jobs, out of their states: each task of a result stage writes
 * its partition's records here in chunks. Each chunk is a value of the reserved map {@value #MAP},
 * replicated to its backups like any other. The job's state only names
 * the run that wrote each partition and its number of chunks ({@link Part}); the submitter reads the
 * chunks of the runs that count, one at a time, then removes them.
 *
 * <p>A chunk's key is {@code <job>/<partition>/<run>/<chunk>}: a partition computed twice (a copy of
 * a late task, a retried task) is written twice, under two runs, and only the run the job counts is
 * read. The others are removed by their coordinator when it hears of them, or by {@link #sweep}.
 */
final class ResultStore {

    private static final System.Logger LOG = System.getLogger(ResultStore.class.getName());

    /** The map that holds the result chunks of every job. */
    static final String MAP = io.fginc.legio.dataset.api.Datasets.SERVICE.controlPrefix() + "results";

    /** Maximum bytes of records grouped in a chunk. A larger record gets a chunk of its own. */
    static final int CHUNK_BYTES = 256 * 1024;

    /**
     * Where a partition's result is: the run that wrote it and how many chunks it wrote.
     *
     * @param run    identifies the run of the task, unique to it
     * @param chunks how many chunks it wrote, from 0
     */
    record Part(long run, int chunks) {}

    private final Maps maps;
    private final Serializer keys;

    ResultStore(Maps maps, Serializer keys) {
        this.maps = maps;
        this.keys = keys;
    }

    /** A partial write cannot be referenced. A fresh run may try the partition again. */
    static final class Unconfirmed extends RuntimeException {
        private static final long serialVersionUID = 1L;

        Unconfirmed(LegioException cause) {
            super(cause);
        }
    }

    /** A writer of partition {@code partition} of job {@code job}'s result, as run {@code run}. */
    Writer writer(String job, int partition, long run) {
        return new Writer(job, partition, run);
    }

    /**
     * The records of {@code part}, partition {@code partition} of job {@code job}'s result, read a
     * chunk at a time; {@code null} when a chunk is missing.
     */
    List<Record> read(String job, int partition, Part part) {
        List<Record> records = new ArrayList<>();
        for (int c = 0; c < part.chunks(); c++) {
            List<Record> chunk = readChunk(job, partition, part, c);
            if (chunk == null) {
                return null;
            }
            records.addAll(chunk);
        }
        return records;
    }

    /** One chunk in partition order, or null if lost. */
    List<Record> readChunk(String job, int partition, Part part, int c) {
        byte[] chunk = maps.get(MAP, key(job, partition, part.run(), c));
        return chunk == null ? null : Codec.decode((byte[]) keys.fromBytes(chunk), Records::readRecords);
    }

    boolean available(String job, int partition, Part part) {
        if (part == null) return false;
        for (int c = 0; c < part.chunks(); c++)
            if (maps.get(MAP, key(job, partition, part.run(), c)) == null) return false;
        return true;
    }

    /** Removes the chunks of {@code part}; a failure leaves them to {@link #sweep}. */
    void remove(String job, int partition, Part part) {
        if (part.chunks() == 0) {
            return;
        }
        // A stopped reader may leave many chunks. Bound the cleanup request too.
        int batch = 256;
        List<byte[]> chunks = new ArrayList<>(Math.min(batch, part.chunks()));
        for (int c = 0; c < part.chunks(); c++) {
            chunks.add(key(job, partition, part.run(), c));
            if (chunks.size() == batch || c == part.chunks() - 1) {
                try {
                    maps.deleteAll(MAP, chunks);
                } catch (RuntimeException e) {
                    LOG.log(
                            System.Logger.Level.DEBUG,
                            () -> "Result chunks of job " + job + " not removed yet: "
                                    + e.getClass().getSimpleName());
                }
                chunks.clear();
            }
        }
    }

    /**
     * Removes the chunks this member is primary for that {@code keep} does not want: those of runs
     * that do not count, of jobs that ended or are gone.
     */
    void sweep(boolean recoverable, Keep keep) {
        List<byte[]> drop = new ArrayList<>();
        for (byte[] key : recoverable ? maps.keys(MAP) : maps.localKeys(MAP)) {
            String text = (String) keys.fromBytes(key);
            if (RecoverableJobs.managed(text) != recoverable) continue;
            int chunkAt = text.lastIndexOf('/');
            int runAt = chunkAt <= 0 ? -1 : text.lastIndexOf('/', chunkAt - 1);
            int partitionAt = runAt <= 0 ? -1 : text.lastIndexOf('/', runAt - 1);
            try {
                if (partitionAt <= 0
                        || !keep.keep(
                                text.substring(0, partitionAt),
                                Integer.parseInt(text.substring(partitionAt + 1, runAt)),
                                Long.parseLong(text.substring(runAt + 1, chunkAt)))) {
                    drop.add(key);
                }
            } catch (NumberFormatException e) {
                drop.add(key);
            }
        }
        if (!drop.isEmpty()) {
            maps.deleteAll(MAP, drop);
        }
    }

    /** Which result chunks a {@link #sweep} keeps. */
    @FunctionalInterface
    interface Keep {
        boolean keep(String job, int partition, long run);
    }

    private byte[] key(String job, int partition, long run, int chunk) {
        return keys.toBytes(job + "/" + partition + "/" + run + "/" + chunk);
    }

    /**
     * Writes one partition's result as its records come. A single record may exceed {@link #CHUNK_BYTES}
     * but must still fit in a map entry. Each write waits for a majority of the copies
     * ({@link Consistency#QUORUM}); while a majority cannot answer (a member just left), it
     * goes to the primary alone for ordinary jobs. Recoverable jobs retry the partition.
     */
    final class Writer implements RecordSink {
        private final String job;
        private final int partition;
        private final long run;
        private final List<Record> buffer = new ArrayList<>();
        private long buffered;
        private int chunks;

        private Writer(String job, int partition, long run) {
            this.job = job;
            this.partition = partition;
            this.run = run;
        }

        @Override
        public void add(byte[] key, byte[] value) {
            long bytes = 8L + (key == null ? 0 : key.length) + value.length;
            if (!buffer.isEmpty() && buffered + bytes > CHUNK_BYTES) {
                flush();
            }
            buffer.add(new Record(key, value));
            buffered += bytes;
            if (buffered >= CHUNK_BYTES) {
                flush();
            }
        }

        /** Writes what is buffered; returns where the partition's result is. */
        Part finish() {
            if (!buffer.isEmpty()) {
                flush();
            }
            return new Part(run, chunks);
        }

        /** Removes what was written: the task failed. */
        void abort() {
            buffer.clear();
            remove(job, partition, new Part(run, chunks));
        }

        private void flush() {
            ByteArrayOutputStream bytes = new ByteArrayOutputStream((int) Math.min(buffered + 4, CHUNK_BYTES * 2L));
            try (DataOutputStream out = new DataOutputStream(bytes)) {
                Records.writeRecords(out, buffer);
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
            byte[] key = key(job, partition, run, chunks);
            byte[] value = keys.toBytes(bytes.toByteArray());
            try {
                maps.set(MAP, key, value, true);
            } catch (LegioException e) {
                if (RecoverableJobs.managed(job)) {
                    chunks++; // include a possibly applied write in abort()
                    throw new Unconfirmed(e);
                }
                maps.set(MAP, key, value, false);
            }
            chunks++;
            buffer.clear();
            buffered = 0;
        }
    }

    /** Writes {@code part} for a job's state. */
    static void write(DataOutput out, Part part) throws IOException {
        out.writeBoolean(part != null);
        if (part != null) {
            out.writeLong(part.run());
            out.writeInt(part.chunks());
        }
    }

    static Part read(DataInput in) throws IOException {
        if (!in.readBoolean()) {
            return null;
        }
        long run = in.readLong();
        int chunks = in.readInt();
        if (chunks < 0) {
            throw new IOException("Malformed job state: " + chunks + " result chunks");
        }
        return new Part(run, chunks);
    }
}
