package io.fginc.legio.batch.internal;

import static java.util.stream.Collectors.groupingBy;
import static java.util.stream.Collectors.mapping;
import static java.util.stream.Collectors.toList;

import io.fginc.legio.ClusterExecutor;
import io.fginc.legio.LegioNode;
import io.fginc.legio.Member;
import io.fginc.legio.MemberContext;
import io.fginc.legio.MemberInfo;
import io.fginc.legio.PersistenceInfo;
import io.fginc.legio.Topology;
import io.fginc.legio.batch.DurableBatches;
import io.fginc.legio.compute.protocol.BatchStatus;
import io.fginc.legio.compute.protocol.BatchStatus.Live;
import io.fginc.legio.compute.protocol.DurableJobs;
import io.fginc.legio.compute.protocol.DurableJobs.Durable;
import io.fginc.legio.coordination.Mandates;
import io.fginc.legio.engine.EngineHost;
import io.fginc.legio.operations.DetachedBatches.DurableProgress;
import io.fginc.legio.operations.DetachedBatches.Protection;
import io.fginc.legio.spi.DeploymentTrust;
import io.fginc.legio.spi.ServiceDirectory.Capability;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Supplier;

/// Local access to a private, versioned registry, and the watch that puts durable batches back to work. The
/// remote operations only read settings and progress.
public final class BatchProvider implements EngineHost.Provider, MemberContext.Attachment, DeploymentTrust {
    private static final System.Logger LOG = System.getLogger(BatchProvider.class.getName());
    public static final Capability SERVICE = BatchStatus.SERVICE;
    /// Opened plans kept by a member, each with its class loader.
    private static final int OPENED = 16;

    private static final Duration WATCH = Duration.ofSeconds(1);
    /// Failed passes before a warning, then between two warnings.
    private static final int QUIET = 60;

    private Mandates mandates;
    private EngineHost host;
    private LegioNode node;
    /// Whether jobs may have disappeared since the last complete pass.
    private final AtomicBoolean changed = new AtomicBoolean(true);

    private final AtomicBoolean resuming = new AtomicBoolean();
    private int failures;
    /// Batches this member computes, by id.
    final Map<String, LiveBatch> live = new ConcurrentHashMap<>();

    final AtomicLong saved = new AtomicLong();
    final AtomicLong failed = new AtomicLong();
    final AtomicLong redone = new AtomicLong();
    private final Map<String, Object> opened = new LinkedHashMap<>(16, 0.75f, true) {
        @Override
        protected boolean removeEldestEntry(Map.Entry<String, Object> eldest) {
            return size() > OPENED;
        }
    };

    @Override
    public Capability capability() {
        return SERVICE;
    }

    @Override
    public List<Capability> requires() {
        return List.of(ClusterExecutor.SERVICE);
    }

    @Override
    public EngineHost.Engine bind(EngineHost host, List<EngineHost.Engine> dependencies) {
        var registry = host.registry().orElseThrow(() -> new IllegalStateException("Batch needs fixed CP voters"));
        mandates = new Mandates(registry, host.membership().self().uuid());
        this.host = host;
        return this;
    }

    @Override
    public List<?> attach(LegioNode member) {
        node = member;
        MemberContext.of(member)
                .engine(DurableJobs.class)
                .recordWith((store, id, decision) -> BatchLog.of(member, store).ask(id, decision));
        return List.of();
    }

    /// Jobs live in the memory of the data members: one of them must come or go for a job to disappear.
    @Override
    public void joined() {
        if (host.membership().self().lite()) return;
        host.scheduler().repeat(WATCH, () -> {
            if (changed.get() && resuming.compareAndSet(false, true)) {
                host.scheduler().execute("batch-resume", this::resume);
            }
        });
    }

    @Override
    public void viewChanged() {
        changed.set(true);
    }

    @Override
    public void memberRestarted(Member member) {
        changed.set(true);
    }

    private void resume() {
        try {
            var persistence = node.persistence();
            if (persistence.phase() == PersistenceInfo.Phase.NONE) {
                changed.set(false); // no durable batch without a persistent map
                return;
            }
            if (node.inMaintenance()
                    || persistence.phase() != PersistenceInfo.Phase.SERVING
                    || !persistence.lostPartitions().isEmpty()) return;
            changed.set(false);
            DurableBatches.resume(node);
            failures = 0;
        } catch (RuntimeException failure) {
            changed.set(true);
            if (MemberContext.of(node).isRunning() && ++failures % QUIET == 0) {
                LOG.log(System.Logger.Level.WARNING, "Durable batches wait to resume: " + failure.getMessage());
            }
        } finally {
            resuming.set(false);
        }
    }

    public Mandates mandates() {
        return mandates;
    }

    public EngineHost host() {
        return host;
    }

    /// What `open` gives for this immutable content, opened once while it stays among the most recent.
    /// A failure is not kept. The type must be the same for every call with one key.
    @SuppressWarnings("unchecked")
    public <V> V opened(String key, Supplier<V> open) {
        synchronized (opened) {
            Object known = opened.get(key);
            if (known == null) opened.put(key, known = open.get());
            return (V) known;
        }
    }

    @Override
    public Class<? extends ClassLoader> loaderType() {
        return CodeLoader.class;
    }

    @Override
    public byte[] handle(Request request) {
        return switch (request.operation()) {
            case DiskAnswer.OPERATION -> DiskAnswer.answer(host.config(), request.payload());
            case BatchStatus.LIVE -> {
                var now = new HashMap<String, Live>();
                live.forEach((id, batch) -> now.put(id, batch.live()));
                yield BatchStatus.encodeLive(now);
            }
            case BatchStatus.PROGRESS -> {
                String id = new String(request.payload(), StandardCharsets.UTF_8);
                yield BatchStatus.encode(progress(id.isEmpty() ? null : id));
            }
            default -> throw new IllegalArgumentException("Unknown batch operation");
        };
    }

    /// What is on disk. The members that compute know the rest.
    private List<DurableProgress> progress(String id) {
        var batches = MemberContext.of(node).engine(DurableJobs.class).durables(id);
        var protection = protection();
        var logs = new HashMap<String, Map<String, BatchLog.Progress>>();
        batches.stream()
                .collect(groupingBy(Durable::store, mapping(Durable::id, toList())))
                .forEach((store, ids) ->
                        logs.put(store, BatchLog.shown(node, store).progress(ids)));
        return batches.stream()
                .map(batch -> {
                    var log = logs.get(batch.store()).get(batch.id());
                    if (log == null) log = new BatchLog.Progress(null, false, batch.start(), 0, 0, 0, 0);
                    long saved = log.next() - batch.start();
                    return new DurableProgress(
                            batch.id(),
                            batch.state(),
                            batch.owner(),
                            log.attempts(),
                            batch.start(),
                            batch.end(),
                            saved,
                            0,
                            log.failed(),
                            log.redone(),
                            log.finished() ? saved : 0,
                            log.savedAt(),
                            batch.output(),
                            protection);
                })
                .toList();
    }

    /// Call it when an attempt starts here, and close the result when it ends.
    public LiveBatch started(String id) {
        var batch = new LiveBatch(this, id, host.clock()::nanos);
        live.put(id, batch);
        return batch;
    }

    void stopped(String id, LiveBatch batch) {
        live.remove(id, batch);
    }

    /// What this member sees of the copies and of the voters.
    public Protection protection() {
        var local = MemberContext.of(node);
        var info = node.info();
        var present = new HashSet<String>();
        var machines = new HashSet<Topology>();
        for (var member : info.members()) {
            if (member.state() != MemberInfo.State.ALIVE) continue;
            present.add(member.member().uuid());
            if (!member.member().lite()) machines.add(member.topology());
        }
        var absent = local.voters().stream()
                .filter(voter -> !present.contains(voter))
                .sorted()
                .toList();
        return new Protection(
                local.backupCount() + 1, info.partitionsAtRisk(), local.voters().size(), absent, machines.size());
    }
}
