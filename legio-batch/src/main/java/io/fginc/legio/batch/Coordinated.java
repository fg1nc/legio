package io.fginc.legio.batch;

import io.fginc.legio.ClusterJobs;
import io.fginc.legio.LegioMap;
import io.fginc.legio.LegioNode;
import io.fginc.legio.Mandatum;
import io.fginc.legio.MemberContext;
import io.fginc.legio.TaskContext;
import io.fginc.legio.api.Consistency;
import io.fginc.legio.api.LegioException;
import io.fginc.legio.batch.internal.BatchLog;
import io.fginc.legio.batch.internal.BatchProvider;
import io.fginc.legio.batch.internal.LiveBatch;
import io.fginc.legio.compute.protocol.BatchRange;
import io.fginc.legio.coordination.Mandates;
import io.fginc.legio.coordination.Mandates.Entry;
import io.fginc.legio.engine.TaskFailure;
import io.fginc.legio.spi.Clock;
import io.fginc.legio.spi.Serializer;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicInteger;

/// ClusterJobs commits the run identifier before scheduling this restartable step.
/// A replay of the step therefore reopens the same prefix even on a different JVM.
record Coordinated<T>(
        long start, long end, Batch.Function<T> function, Batch.Credits credits, String output, String pages)
        implements ClusterJobs.Step, BatchRange {
    /// A segment ends at the first of these limits.
    static final int SEGMENT_ROWS = 256;

    private static final int SEGMENT_BYTES = 4 * 1024 * 1024;
    /// Rows copied at once to the output. Each waits for the disk, partitions do not wait for each other.
    private static final int WRITERS = 32;
    /// Time for a lost member to leave the view.
    private static final int RETRY_MILLIS = 500;

    private static final System.Logger LOG = System.getLogger(Coordinated.class.getName());

    @Override
    public String store() {
        return function instanceof Plan.Frozen<T> frozen ? frozen.objects() : null;
    }

    /// What a durable batch keeps besides its segments.
    ///
    /// @param accepted digest of the plan accepted beforehand
    /// @param profile what each decision checks first
    private record Durable(String id, String accepted, DiskProfile profile, BatchLog log) {
        /// Copies the last decision beside the objects, for a backup.
        void advance(Entry entry, boolean finished) throws InterruptedException {
            var root = Manifest.of(entry);
            var counts = root.counts();
            var progress = new BatchLog.Progress(
                    entry.checkpoint(),
                    finished,
                    root.next(),
                    counts.attempts(),
                    counts.failed(),
                    counts.redone(),
                    counts.savedAt());
            Blobs.confirmed(() -> log.advance(id, progress));
        }
    }

    record Identity() implements Mandatum<String> {
        @Override
        public String call(TaskContext context) {
            return MemberContext.of(context.legio()).newId();
        }
    }

    @Override
    public Object apply(TaskContext context, Object previous) throws Exception {
        if (!(function instanceof Plan.Frozen<T> frozen)) return run(context, (String) previous, null);
        // Every attempt checks its inputs again, and reads the results with the frozen classes.
        var opened = frozen.open(context.legio());
        opened.checkArtifacts();
        var maps = new ArrayList<>(ObjectStore.maps(frozen.objects()));
        maps.add(output);
        var profile = new DiskProfile(context.legio(), maps);
        var log = BatchLog.of(context.legio(), frozen.objects());
        var durable = new Durable(Catalog.id((String) previous), frozen.digest(), profile, log);
        try {
            return opened.loader().run(() -> run(context, (String) previous, durable));
        } finally {
            Catalog.undoLate(context.legio(), frozen.objects(), durable.id(), output);
        }
    }

    /// @param durable null when the maps may stay in memory: the first attempt then opens the record
    private Object run(TaskContext context, String id, Durable durable) throws Exception {
        var engine = MemberContext.of(context.legio()).engine(BatchProvider.class);
        if (engine == null) throw new IllegalStateException("Enable Batch.COORDINATION on each coordinator");
        try (var live = engine.started(durable == null ? id : durable.id())) {
            return run(context, id, durable, engine, live);
        }
    }

    private Object run(TaskContext context, String id, Durable durable, BatchProvider engine, LiveBatch live)
            throws Exception {
        var node = context.legio();
        var local = MemberContext.of(node);
        var registry = engine.mandates();
        var segments = new Blobs(local, context.<String, byte[]>map(pages).withConsistency(Consistency.QUORUM));
        String accepted = durable == null ? null : durable.accepted();
        // The former attempt took what it had computed with it: at most the segment in progress.
        var entry = Manifest.acquire(
                registry,
                id,
                start,
                local.newId(),
                accepted,
                prefix -> live.redone(Math.min(SEGMENT_ROWS, end - prefix.next())));
        if (durable != null) durable.advance(entry, false);
        while (entry.active()) {
            Manifest.verify(registry, entry);
            try {
                entry = Manifest.of(entry).next() == end
                        ? Manifest.close(registry, entry)
                        : commit(node, registry, entry, segments, durable, live);
            } catch (ExecutionException lost) {
                if (lost.getCause() instanceof TaskFailure
                        || !(lost.getCause() instanceof LegioException)
                        || node.inMaintenance()) throw lost;
                LOG.log(
                        System.Logger.Level.INFO,
                        "Batch " + id + " lost a packet and starts it again: "
                                + lost.getCause().getMessage());
                Thread.sleep(RETRY_MILLIS);
                entry = Manifest.retry(
                        registry,
                        entry,
                        local.newId(),
                        accepted,
                        prefix -> live.redone(live.live().unsaved()));
                if (durable != null) durable.advance(entry, false);
            }
        }

        // Only the immutable winning chain may feed the public map. An interrupted
        // copy can be repeated after takeover without calling the user function.
        var rows = context.<Long, Object>map(output).withConsistency(Consistency.QUORUM);
        var chain = materialize(Manifest.of(entry), segments, local.serializer(), rows, live);
        // The record is closed: a segment outside of the chain will never enter it.
        Blobs.confirmed(() -> segments.retain(chain));
        if (durable != null) durable.advance(entry, true);
        return new ClusterJobs.MapOutput(output, end - start);
    }

    /// Computes up to [#SEGMENT_ROWS] indices after the committed prefix, in one segment or more if the
    /// results are large. Workers are chosen again on each call.
    private Entry commit(
            LegioNode node, Mandates registry, Entry entry, Blobs segments, Durable durable, LiveBatch live)
            throws Exception {
        long next = Manifest.of(entry).next();
        long limit = next + Math.min(SEGMENT_ROWS, end - next);
        var local = MemberContext.of(node);
        var format = local.serializer();
        var batch = new Batch<>(next, limit, function);
        var rows = new ArrayList<byte[]>();
        var failures = new AtomicInteger();
        long bytes = 0;
        long saved = 0;
        try (var run = AdaptiveRun.<T>detached(node)) {
            while (run.advance(batch, credits, row -> {
                rows.add(format.toBytes(row));
                if (row instanceof Batch.Failure<?>) failures.incrementAndGet();
            })) {
                bytes += rows.getLast().length;
                next++;
                if (next < limit && bytes < SEGMENT_BYTES) {
                    live.computed(run.answered() - saved);
                    continue;
                }
                int failed = failures.getAndSet(0);
                entry = publish(registry, entry, segments, durable, rows, failed, local.clock());
                saved += rows.size();
                live.saved(rows.size(), failed, run.answered() - saved);
                rows.clear();
                bytes = 0;
            }
        }
        return entry;
    }

    /// The registry names the segment only after two copies confirmed it. A superseded attempt may still
    /// write its segment, which no root will ever name.
    private Entry publish(
            Mandates registry,
            Entry entry,
            Blobs segments,
            Durable durable,
            List<byte[]> rows,
            long failed,
            Clock clock)
            throws InterruptedException {
        var root = Manifest.of(entry);
        var segment = new Segment(root.next(), root.head(), List.copyOf(rows));
        byte[] encoded = segment.encode();
        String digest = Blobs.confirmed(() -> segments.put(Segment.KIND, encoded));
        if (durable != null) durable.profile().recheck();
        var next =
                Manifest.publish(registry, entry, segment.end(), digest, segment.end() == end, failed, clock.millis());
        if (durable != null) durable.advance(next, false);
        return next;
    }

    /// @return digests of the chain
    private Set<String> materialize(
            Manifest root, Blobs segments, Serializer format, LegioMap<Long, Object> rows, LiveBatch live)
            throws InterruptedException, ExecutionException {
        if (root.next() != end) throw new IllegalStateException("Incomplete batch");
        var chain = new HashSet<String>();
        String head = root.head();
        long limit = end;
        try (var writers =
                Executors.newFixedThreadPool(WRITERS, Thread.ofVirtual().factory())) {
            while (limit > start) {
                String digest = head;
                var segment = Segment.decode(Blobs.confirmed(() -> segments.get(Segment.KIND, digest)));
                if (segment.end() != limit || segment.start() < start || segment.start() >= limit) {
                    throw new IllegalStateException("Invalid batch segment " + digest);
                }
                copy(segment, format, rows, writers);
                live.written(segment.rows().size());
                chain.add(digest);
                limit = segment.start();
                head = segment.previous();
            }
        }
        if (!head.isEmpty()) throw new IllegalStateException("Unexpected preceding segment");
        return chain;
    }

    private static void copy(Segment segment, Serializer format, LegioMap<Long, Object> rows, ExecutorService writers)
            throws InterruptedException, ExecutionException {
        var writes = new ArrayList<Future<?>>();
        try {
            for (int i = 0; i < segment.rows().size(); i++) {
                long index = segment.start() + i;
                if (!(format.fromBytes(segment.rows().get(i)) instanceof Batch.Result<?> row) || row.index() != index) {
                    throw new IllegalStateException("Invalid batch row " + index);
                }
                writes.add(writers.submit(() -> {
                    Blobs.confirmed(() -> rows.set(index, row));
                    return null;
                }));
            }
            for (var write : writes) write.get();
        } finally {
            for (var write : writes) write.cancel(true);
        }
    }
}
