package io.fginc.legio.batch;

import io.fginc.legio.LegioNode;
import io.fginc.legio.Member;
import io.fginc.legio.MemberContext;
import io.fginc.legio.compute.protocol.BatchProgress;
import io.fginc.legio.compute.protocol.PaidCompute;
import io.fginc.legio.compute.protocol.WorkerCapacity;
import io.fginc.legio.engine.Compute;
import io.fginc.legio.spi.Serializer;
import io.fginc.legio.spi.ServiceDirectory;
import io.fginc.legio.spi.ServiceScheduler;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Objects;
import java.util.TreeMap;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.LongFunction;
import java.util.function.LongSupplier;
import java.util.stream.Collectors;

/// Only the caller mutates the dispatch queues. Execution slots return on completion,
/// but the window holds both payload and packet credits until delivery, in index order.
final class AdaptiveRun<T> implements AutoCloseable {
    private final Compute compute;
    private final Serializer serializer;
    private final LongSupplier nanos;
    private final Compute.Context context;
    private final ArrayDeque<Worker> available = new ArrayDeque<>();
    private final LinkedHashSet<Flight> running = new LinkedHashSet<>();
    private final Function<Member, CompletableFuture<Boolean>> capacity;
    private final ServiceScheduler scheduler;
    /// Packets not delivered yet, by first index. A worker can compute its own ranges ahead of others.
    private final TreeMap<Long, Flight> window = new TreeMap<>();

    private LegioNode coordinator;

    static <T> AdaptiveRun<T> detached(LegioNode node) {
        var run = AdaptiveRun.<T>open(node);
        run.coordinator = node;
        return run;
    }

    static <T> AdaptiveRun<T> open(LegioNode node) {
        var local = MemberContext.of(node);
        var engine = local.engine(PaidCompute.class);
        if (engine == null) throw new IllegalStateException("Enable the compute service on the submitting node");
        var directory = node.serviceDirectory();
        var targets = directory.targets(Compute.WORKER).stream()
                .collect(Collectors.toMap(ServiceDirectory.Target::uuid, Function.identity()));
        var workers = node.members().stream()
                .filter(member -> targets.containsKey(member.uuid()))
                .toList();
        return new AdaptiveRun<T>(
                engine,
                local,
                local.clock()::nanos,
                workers,
                member -> WorkerCapacity.available(directory, targets.get(member.uuid()), engine.payer()));
    }

    AdaptiveRun(
            Compute compute,
            MemberContext local,
            LongSupplier nanos,
            List<Member> workers,
            Function<Member, CompletableFuture<Boolean>> capacity) {
        if (workers.isEmpty()) throw new IllegalStateException("No available compute worker");
        this.compute = compute;
        this.serializer = local.serializer();
        this.capacity = capacity;
        this.scheduler = local.scheduler();
        this.nanos = nanos;
        context = new Compute.Context(local.newId(), "BATCH", -1, 0);
        for (Member member : workers) available.add(new Worker(member));
    }

    /// Most ranges to look at for a free worker.
    private static final int LOOK_AHEAD = 256;

    private LongFunction<Batch.Placement> placement;
    /// What has not been submitted of the ranges read so far, in index order. Others start at `planned`.
    private final ArrayList<Range> ranges = new ArrayList<>();
    private long planned;

    AdaptiveRun<T> placement(LongFunction<Batch.Placement> placement) {
        this.placement = Objects.requireNonNull(placement, "placement");
        return this;
    }

    /// Reads ranges up to the given position. False when the batch has fewer left.
    private boolean known(int position, Batch<T> batch) {
        while (ranges.size() <= position && planned < batch.toExclusive()) {
            Member owner = null;
            long end = batch.toExclusive();
            if (placement != null) {
                var range = Objects.requireNonNull(placement.apply(planned), "placement result");
                if (range.toExclusive() <= planned) {
                    throw new IllegalArgumentException("Placement must advance the index");
                }
                owner = range.owner();
                end = Math.min(end, range.toExclusive());
            }
            ranges.add(new Range(owner, planned, end));
            planned = end;
        }
        return position < ranges.size();
    }

    /// The first range that a free worker owns, then the first one on the host of a free worker, then
    /// the first range for any of them. The end of `available` holds the workers already refused in
    /// this pass, `candidates` excludes them.
    ///
    /// Delivery follows the indices, so a packet computed ahead keeps its credits until everything
    /// before it is delivered. A range is eligible only if `packets`, the credits left, also cover what
    /// has not been submitted before it. Otherwise packets of remote ranges would leave no credits to
    /// compute the first one on several workers, or at all.
    private Choice choose(Batch<T> batch, int candidates, long packets) {
        var free = available.stream().limit(candidates).toList();
        Choice sameHost = null;
        if (placement != null) {
            var before = new long[free.size()];
            boolean eligible = true;
            for (int i = 0; eligible && i < LOOK_AHEAD && known(i, batch); i++) {
                var range = ranges.get(i);
                eligible = false;
                for (int w = 0; w < before.length; w++) {
                    if (before[w] >= packets) continue;
                    eligible = true;
                    Worker worker = free.get(w);
                    if (worker.member.uuid().equals(range.owner.uuid())) return new Choice(worker, range);
                    if (sameHost == null && worker.member.host().equals(range.owner.host())) {
                        sameHost = new Choice(worker, range);
                    }
                    before[w] += Math.ceilDiv(range.end - range.next, worker.size);
                }
            }
        }
        return sameHost != null ? sameHost : new Choice(free.getFirst(), ranges.getFirst());
    }

    long nowNanos() {
        return nanos.getAsLong();
    }

    String jobId() {
        return context.job();
    }

    void run(Batch<T> batch, Batch.Credits credits, Consumer<? super Batch.Result<T>> consumer)
            throws InterruptedException, ExecutionException {
        try (this) {
            while (advance(batch, credits, consumer)) {
                // Consume each index before releasing its packet credit.
            }
        }
    }

    /// First index of the packet being delivered, or of the next one.
    private long position;

    private long remaining;
    private long lastCost = 1;
    private long answered;
    private boolean started;
    private java.util.Iterator<Batch.Result<T>> current;
    private long currentEnd;

    /// Indices computed so far, delivered to the consumer or not.
    long answered() {
        return answered;
    }

    boolean advance(Batch<T> batch, Batch.Credits credits, Consumer<? super Batch.Result<T>> consumer)
            throws InterruptedException, ExecutionException {
        if (!started) {
            position = planned = batch.fromInclusive();
            remaining = credits.maxBytes();
            started = true;
        }
        if (current == null) {
            if (position == batch.toExclusive()) return false;
            fill(batch, credits);
            if (current == null) {
                var flight = window.get(position);
                deliver(flight.reply.resultNow().bytes, position + flight.count);
            }
        }
        Batch.checkInterrupted();
        consumer.accept(current.next());
        if (!current.hasNext()) {
            current = null;
            var flight = window.remove(position);
            if (flight != null) remaining += flight.cost;
            position = currentEnd;
        }
        return true;
    }

    private void deliver(byte[] bytes, long end) {
        current = decode(bytes).iterator();
        currentEnd = end;
    }

    /// Returns once the packet at `position` can be delivered.
    private void fill(Batch<T> batch, Batch.Credits credits) throws InterruptedException, ExecutionException {
        while (!window.containsKey(position) || running.contains(window.get(position))) {
            Batch.checkInterrupted();
            boolean saturated = false;
            int candidates = available.size();
            while (candidates > 0 && window.size() < credits.maxPackets() && known(0, batch)) {
                Batch.checkInterrupted();
                long packets = Math.min(credits.maxPackets() - window.size(), remaining / lastCost);
                var choice = choose(batch, candidates, packets);
                byte[] request = encode(batch, credits, choice);
                // The cost was that of the previous request. This one must still leave room for the first range.
                if (choice.range != ranges.getFirst() && 2 * cost(request, credits) > remaining) {
                    choice = choose(batch, candidates, 1);
                    request = encode(batch, credits, choice);
                }
                candidates--;
                Worker worker = choice.worker;
                Range range = choice.range;
                long end = choice.end();
                long cost = cost(request, credits);
                lastCost = cost;
                if (cost > credits.maxBytes()) throw new IllegalArgumentException("Packet exceeds byte credits");
                if (cost > remaining) break;
                if (!compute.await(capacity.apply(worker.member))) {
                    // A detached coordinator already occupies a compute slot. If all slots
                    // are held by coordinators, waiting for another one would deadlock.
                    if (coordinator != null && window.isEmpty() && candidates == 0) {
                        Batch.checkInterrupted();
                        deliver(work(batch, credits, choice).call(coordinator), end);
                        answered += end - range.next;
                        submitted(range, end);
                        return;
                    }
                    saturated = true;
                    available.remove(worker);
                    available.addLast(worker);
                    continue;
                }
                Batch.checkInterrupted();
                remaining -= cost;
                available.remove(worker);
                long started = nanos.getAsLong();
                var task = compute.submit(worker.member, request, context);
                var flight = new Flight(
                        worker,
                        (int) (end - range.next),
                        cost,
                        task,
                        task.thenApply(bytes -> new Reply(bytes, nanos.getAsLong() - started)));
                window.put(range.next, flight);
                running.add(flight);
                submitted(range, end);
            }

            // A slow packet must not prevent a previously saturated member from rejoining.
            boolean retry = saturated
                    && known(0, batch)
                    && window.size() < credits.maxPackets()
                    && remaining > credits.maxReplyBytes();
            // Only a request that grows from one packet to the next can use up the credits kept above.
            if (running.isEmpty() && !retry) throw new IllegalArgumentException("Packet exceeds byte credits");
            var first = window.get(position);
            if (first == null || !first.reply.isDone()) awaitProgress(retry);
            for (var iterator = running.iterator(); iterator.hasNext(); ) {
                var flight = iterator.next();
                if (!flight.reply.isDone()) continue;
                var reply = compute.await(flight.reply);
                flight.worker.observe(flight.count, reply, credits.maxReplyBytes());
                answered += flight.count;
                available.add(flight.worker);
                iterator.remove();
            }
        }
    }

    private Request<T> work(Batch<T> batch, Batch.Credits credits, Choice choice) {
        var packet = new Batch.Packet<>(choice.range.next, choice.end(), batch.function());
        return new Request<>(context.job(), packet, credits.maxReplyBytes());
    }

    private byte[] encode(Batch<T> batch, Batch.Credits credits, Choice choice) {
        return MemberContext.encodeTask(work(batch, credits, choice));
    }

    private static long cost(byte[] request, Batch.Credits credits) {
        return (long) request.length + credits.maxReplyBytes();
    }

    private void submitted(Range range, long end) {
        range.next = end;
        if (end == range.end) ranges.remove(range);
    }

    @Override
    public void close() {
        for (var flight : running) flight.task.cancel(true);
        running.clear();
        window.clear();
        current = null;
    }

    private void awaitProgress(boolean retry) throws InterruptedException, ExecutionException {
        var signals = new ArrayList<CompletableFuture<?>>();
        for (var flight : running) signals.add(flight.reply);
        if (!retry) {
            compute.await(CompletableFuture.anyOf(signals.toArray(CompletableFuture<?>[]::new)));
            return;
        }
        var wake = new CompletableFuture<Void>();
        signals.add(wake);
        var timer = scheduler.schedule(Duration.ofMillis(25), () -> wake.complete(null));
        try {
            compute.await(CompletableFuture.anyOf(signals.toArray(CompletableFuture<?>[]::new)));
        } finally {
            timer.cancel();
        }
    }

    @SuppressWarnings("unchecked")
    private List<Batch.Result<T>> decode(byte[] bytes) {
        return (List<Batch.Result<T>>) serializer.fromBytes(bytes);
    }

    private record Request<T>(String job, Batch.Packet<T> packet, int limit) implements MemberContext.BinaryTask {
        @Override
        public byte[] call(LegioNode member) throws InterruptedException {
            var local = MemberContext.of(member);
            long start = local.clock().nanos();
            var results = packet.evaluate(member);
            byte[] bytes = local.serializer().toBytes(results);
            if (bytes.length > limit) throw new IllegalStateException("Batch reply exceeds " + limit + " bytes");
            int errors = 0;
            for (var result : results) if (result instanceof Batch.Failure<?>) errors++;
            local.engine(BatchProgress.Source.class)
                    .batches()
                    .record(job, results.size(), errors, local.clock().nanos() - start);
            return bytes;
        }
    }

    private record Reply(byte[] bytes, long nanos) {}

    /// Indices close to one owner. A packet never crosses the end of a range.
    private static final class Range {
        private final Member owner;
        private final long end;
        private long next;

        Range(Member owner, long next, long end) {
            this.owner = owner;
            this.next = next;
            this.end = end;
        }
    }

    private record Choice(Worker worker, Range range) {
        long end() {
            return range.next + Math.min(worker.size, range.end - range.next);
        }
    }

    private record Flight(
            Worker worker, int count, long cost, CompletableFuture<byte[]> task, CompletableFuture<Reply> reply) {}

    private static final class Worker {
        private final Member member;
        private int size = 8;
        private double nanosPerIndex;

        Worker(Member member) {
            this.member = member;
        }

        // Target 250 ms, growing at most twofold and leaving headroom for variable outputs.
        void observe(int count, Reply reply, int limit) {
            double sample = Math.max(1, reply.nanos) / (double) count;
            nanosPerIndex = nanosPerIndex == 0 ? sample : 0.75 * nanosPerIndex + 0.25 * sample;
            int byTime = (int) (250_000_000 / nanosPerIndex);
            int byBytes = (int) (0.8 * limit * count / Math.max(1, reply.bytes.length));
            size = Math.clamp(Math.min(byTime, byBytes), 1, Math.min(4096, 2 * count));
        }
    }
}
