package io.fginc.legio.compute;

import io.fginc.legio.Member;
import io.fginc.legio.TaskActivity;
import io.fginc.legio.api.LegioException;
import io.fginc.legio.compute.protocol.Failure;
import io.fginc.legio.compute.protocol.Message;
import io.fginc.legio.compute.protocol.MessageType;
import io.fginc.legio.compute.protocol.Messenger;
import io.fginc.legio.engine.Compute.Context;
import io.fginc.legio.engine.EngineHost.Membership;
import io.fginc.legio.spi.BoundedInput;
import io.fginc.legio.spi.Clock;
import java.io.DataInput;
import java.io.DataOutput;
import java.io.IOException;
import java.lang.management.ManagementFactory;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;

/// Local bounded execution journal. Collection is a read-only RPC, never a compute task.
final class TaskMonitor {
    static final int LIMIT = 64;
    private static final long TTL = Duration.ofMinutes(10).toNanos();
    private final Clock clock;
    private final ArrayDeque<Execution> active = new ArrayDeque<>();
    private final ArrayDeque<Finished> recent = new ArrayDeque<>();

    private record Finished(long at, TaskActivity activity) {}

    TaskMonitor(Clock clock) {
        this.clock = clock;
    }

    /// Keep a sample of running tasks even under sustained load. Never retain payloads or results.
    Execution begin(Context context, String caller, long generation, long id) {
        var execution = new Execution(context, caller, generation, id);
        synchronized (this) {
            if (active.size() == LIMIT) active.removeLast();
            active.addFirst(execution);
        }
        return execution;
    }

    private void expire(long now) {
        while (!recent.isEmpty() && now - recent.getLast().at() >= TTL) recent.removeLast();
    }

    synchronized List<TaskActivity> snapshot() {
        long now = clock.nanos();
        expire(now);
        var tasks = new ArrayList<TaskActivity>();
        for (var task : active) tasks.add(task.sample(now, "RUNNING", -1, ""));
        for (var done : recent) {
            if (tasks.size() == LIMIT) break;
            tasks.add(done.activity());
        }
        return List.copyOf(tasks);
    }

    final class Execution {
        final Context context;
        final String caller;
        final long generation;
        final long id;
        final long started = clock.millis();
        final long thread =
                Thread.currentThread().isVirtual() ? -1 : Thread.currentThread().threadId();
        final long startCpu = cpu(thread);
        final long startBytes = allocated(thread);
        final long start = clock.nanos();

        Execution(Context context, String caller, long generation, long id) {
            this.context = context;
            this.caller = caller;
            this.generation = generation;
            this.id = id;
        }

        void finish(boolean cancelled, Throwable failure, long size) {
            long now = clock.nanos();
            String status = cancelled ? "CANCELLED" : failure != null ? "FAILED" : "SUCCEEDED";
            String error =
                    failure == null || cancelled ? "" : failure.getClass().getName();
            var task = sample(
                    now,
                    status,
                    cancelled || failure != null ? -1 : size,
                    error.substring(0, Math.min(128, error.length())));
            synchronized (TaskMonitor.this) {
                active.remove(this);
                if (recent.size() == LIMIT) recent.removeLast();
                recent.addFirst(new Finished(clock.nanos(), task));
            }
        }

        TaskActivity sample(long now, String state, long size, String error) {
            return new TaskActivity(
                    context.job(),
                    context.kind(),
                    context.stage(),
                    context.attempt(),
                    caller,
                    generation,
                    id,
                    started,
                    now - start,
                    delta(startCpu, cpu(thread)),
                    delta(startBytes, allocated(thread)),
                    state,
                    size,
                    error);
        }
    }

    private static long delta(long start, long end) {
        return start < 0 || end < start ? -1 : end - start;
    }

    // Never use JVM-wide deltas or the carrier's counters. A carrier can run many other tasks.
    private static long cpu(long thread) {
        if (thread < 0) return -1;
        try {
            var bean = ManagementFactory.getThreadMXBean();
            return bean.isThreadCpuTimeSupported() && bean.isThreadCpuTimeEnabled()
                    ? bean.getThreadCpuTime(thread)
                    : -1;
        } catch (RuntimeException | LinkageError unavailable) {
            return -1;
        }
    }

    private static long allocated(long thread) {
        if (thread < 0) return -1;
        try {
            if (ManagementFactory.getThreadMXBean() instanceof com.sun.management.ThreadMXBean bean
                    && bean.isThreadAllocatedMemorySupported()
                    && bean.isThreadAllocatedMemoryEnabled()) {
                return bean.getThreadAllocatedBytes(thread);
            }
        } catch (RuntimeException | LinkageError unavailable) {
            return -1;
        }
        return -1;
    }

    private record Query(String member, long generation) implements Message {
        static final MessageType<Query> TYPE =
                new MessageType<>(82, Query.class, in -> new Query(in.readUTF(), in.readLong()));

        @Override
        public void write(DataOutput out) throws IOException {
            out.writeUTF(member);
            out.writeLong(generation);
        }
    }

    private record Report(String member, long generation, List<TaskActivity> tasks) implements Message {
        static final MessageType<Report> TYPE = new MessageType<>(83, Report.class, Report::read);

        private static Report read(DataInput in) throws IOException {
            String member = in.readUTF();
            long generation = in.readLong();
            int n = BoundedInput.count(in, 8);
            if (n > LIMIT) throw new IOException("Too many task samples");
            var tasks = new ArrayList<TaskActivity>(n);
            for (int i = 0; i < n; i++) {
                tasks.add(new TaskActivity(
                        in.readUTF(),
                        in.readUTF(),
                        in.readInt(),
                        in.readLong(),
                        in.readUTF(),
                        in.readLong(),
                        in.readLong(),
                        in.readLong(),
                        in.readLong(),
                        in.readLong(),
                        in.readLong(),
                        in.readUTF(),
                        in.readLong(),
                        in.readUTF()));
            }
            return new Report(member, generation, List.copyOf(tasks));
        }

        @Override
        public void write(DataOutput out) throws IOException {
            out.writeUTF(member);
            out.writeLong(generation);
            out.writeInt(tasks.size());
            for (var task : tasks) {
                out.writeUTF(task.job());
                out.writeUTF(task.kind());
                out.writeInt(task.stage());
                out.writeLong(task.attempt());
                out.writeUTF(task.caller());
                out.writeLong(task.generation());
                out.writeLong(task.task());
                out.writeLong(task.startedMillis());
                out.writeLong(task.durationNanos());
                out.writeLong(task.cpuNanos());
                out.writeLong(task.allocatedBytes());
                out.writeUTF(task.state());
                out.writeLong(task.resultBytes());
                out.writeUTF(task.error());
            }
        }
    }

    void register(Membership membership, Messenger messenger) {
        messenger.register(Report.TYPE);
        messenger.register(Query.TYPE, q -> {
            if (!membership.self().uuid().equals(q.member()) || membership.generation(q.member()) != q.generation()) {
                return new Failure("Stale task probe");
            }
            return new Report(q.member(), q.generation(), snapshot());
        });
    }

    CompletableFuture<List<TaskActivity>> read(Member target, Membership membership, Messenger messenger) {
        if (!membership.view().members().contains(target)) {
            return CompletableFuture.failedFuture(new LegioException("Unknown executor"));
        }
        if (membership.self().uuid().equals(target.uuid())) return CompletableFuture.completedFuture(snapshot());
        long generation = membership.generation(target.uuid());
        return messenger.request(target, new Query(target.uuid(), generation)).thenApply(reply -> {
            if (reply instanceof Report report
                    && report.member().equals(target.uuid())
                    && report.generation() == generation
                    && membership.generation(target.uuid()) == generation
                    && membership.view().members().contains(target)) return report.tasks();
            throw new LegioException("Executor unavailable");
        });
    }
}
