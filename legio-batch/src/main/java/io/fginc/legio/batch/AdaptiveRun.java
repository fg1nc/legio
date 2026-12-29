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
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.LongFunction;
import java.util.function.LongSupplier;
import java.util.stream.Collectors;

/// Only the caller mutates the dispatch queues. Execution slots return on completion,
/// but the ordered window holds both payload and packet credits until delivery.
final class AdaptiveRun<T> implements AutoCloseable {
    private final Compute compute;
    private final Serializer serializer;
    private final LongSupplier nanos;
    private final Compute.Context context;
    private final ArrayDeque<Worker> available = new ArrayDeque<>();
    private final LinkedHashSet<Flight> running = new LinkedHashSet<>();
    private final Function<Member, CompletableFuture<Boolean>> capacity;
    private final ServiceScheduler scheduler;
    private final ArrayDeque<Flight> window = new ArrayDeque<>();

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

    private LongFunction<Batch.Placement> placement;
    private Batch.Placement range;

    AdaptiveRun<T> placement(LongFunction<Batch.Placement> placement) {
        this.placement = Objects.requireNonNull(placement, "placement");
        return this;
    }

    // Only the unsubmitted suffix can be stolen. A packet never crosses an ownership boundary.
    // The tail of the queue holds saturated workers already probed in this pass.
    private long preferOwner(int candidates, long limit) {
        if (placement == null) return limit;
        if (range == null || next == range.toExclusive()) {
            range = Objects.requireNonNull(placement.apply(next), "placement result");
            if (range.toExclusive() <= next) throw new IllegalArgumentException("Placement must advance the index");
        }
        Member owner = range.owner();
        Worker preferred = null;
        for (Worker worker : available) {
            if (candidates-- == 0) break;
            if (worker.member.uuid().equals(owner.uuid())) {
                preferred = worker;
                break;
            }
            if (preferred == null && worker.member.host().equals(owner.host())) preferred = worker;
        }
        if (preferred != null && preferred != available.getFirst()) {
            available.remove(preferred);
            available.addFirst(preferred);
        }
        return Math.min(limit, range.toExclusive());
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

    private long next;
    private long remaining;
    private long answered;
    private boolean started;
    private java.util.Iterator<Batch.Result<T>> current;

    /// Indices computed so far, delivered to the consumer or not.
    long answered() {
        return answered;
    }

    boolean advance(Batch<T> batch, Batch.Credits credits, Consumer<? super Batch.Result<T>> consumer)
            throws InterruptedException, ExecutionException {
        if (!started) {
            next = batch.fromInclusive();
            remaining = credits.maxBytes();
            started = true;
        }
        if (current == null) {
            if (next == batch.toExclusive() && window.isEmpty()) return false;
            fill(batch, credits);
            if (current == null)
                current = decode(window.getFirst().reply.resultNow().bytes).iterator();
        }
        Batch.checkInterrupted();
        consumer.accept(current.next());
        if (!current.hasNext()) {
            current = null;
            if (!window.isEmpty()) remaining += window.removeFirst().cost;
        }
        return true;
    }

    private void fill(Batch<T> batch, Batch.Credits credits) throws InterruptedException, ExecutionException {
        while (window.isEmpty() || running.contains(window.getFirst())) {
            Batch.checkInterrupted();
            boolean saturated = false;
            int candidates = available.size();
            while (next < batch.toExclusive() && candidates > 0 && window.size() < credits.maxPackets()) {
                Batch.checkInterrupted();
                long limit = preferOwner(candidates--, batch.toExclusive());
                Worker worker = available.getFirst();
                long end = next + Math.min(worker.size, limit - next);
                var packet = new Batch.Packet<>(next, end, batch.function());
                var work = new Request<>(context.job(), packet, credits.maxReplyBytes());
                byte[] request = MemberContext.encodeTask(work);
                long cost = (long) request.length + credits.maxReplyBytes();
                if (cost > credits.maxBytes()) throw new IllegalArgumentException("Packet exceeds byte credits");
                if (cost > remaining) break;
                if (!compute.await(capacity.apply(worker.member))) {
                    // A detached coordinator already occupies a compute slot. If all slots
                    // are held by coordinators, waiting for another one would deadlock.
                    if (coordinator != null && window.isEmpty() && candidates == 0) {
                        Batch.checkInterrupted();
                        var reply = work.call(coordinator);
                        current = decode(reply).iterator();
                        answered += end - next;
                        next = end;
                        return;
                    }
                    saturated = true;
                    available.addLast(available.removeFirst());
                    continue;
                }
                Batch.checkInterrupted();
                remaining -= cost;
                available.removeFirst();
                long started = nanos.getAsLong();
                var task = compute.submit(worker.member, request, context);
                var flight = new Flight(
                        worker,
                        (int) (end - next),
                        cost,
                        task,
                        task.thenApply(bytes -> new Reply(bytes, nanos.getAsLong() - started)));
                window.add(flight);
                running.add(flight);
                next = end;
            }

            // A slow packet must not prevent a previously saturated member from rejoining.
            boolean retry = saturated
                    && next < batch.toExclusive()
                    && window.size() < credits.maxPackets()
                    && remaining > credits.maxReplyBytes();
            if (window.isEmpty() || !window.getFirst().reply.isDone()) awaitProgress(retry);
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
