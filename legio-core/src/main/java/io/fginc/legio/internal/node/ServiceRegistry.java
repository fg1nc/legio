package io.fginc.legio.internal.node;

import io.fginc.legio.api.LegioException;
import io.fginc.legio.engine.Compute;
import io.fginc.legio.internal.cluster.MemberRecord;
import io.fginc.legio.internal.cluster.MemberState;
import io.fginc.legio.internal.cluster.SwimMembership;
import io.fginc.legio.internal.net.Failure;
import io.fginc.legio.internal.net.Messenger;
import io.fginc.legio.internal.net.Wire;
import io.fginc.legio.internal.time.Scheduler;
import io.fginc.legio.spi.Clock;
import io.fginc.legio.spi.Connector;
import io.fginc.legio.spi.MemberService;
import io.fginc.legio.spi.Message;
import io.fginc.legio.spi.MessageType;
import io.fginc.legio.spi.ServiceDirectory;
import java.io.DataOutput;
import java.io.IOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.ServiceConfigurationError;
import java.util.ServiceLoader;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Collectors;

/// One directory per process. Only the envelope belongs to the core. The provider owns
/// the operation names and payloads and is never loaded from a message.
final class ServiceRegistry implements ServiceDirectory {
    private static final System.Logger LOG = System.getLogger(ServiceRegistry.class.getName());

    record Call(Target target, long id, String operation, long budgetNanos, byte[] payload) implements Message {
        static final MessageType<Call> TYPE = new MessageType<>(
                180,
                Call.class,
                in -> new Call(
                        new Target(in.readUTF(), in.readLong(), new Capability(in.readUTF(), in.readInt())),
                        in.readLong(),
                        in.readUTF(),
                        in.readLong(),
                        Wire.readBytes(in)));

        @Override
        public void write(DataOutput out) throws IOException {
            out.writeUTF(target.uuid());
            out.writeLong(target.generation());
            out.writeUTF(target.capability().name());
            out.writeInt(target.capability().version());
            out.writeLong(id);
            out.writeUTF(operation);
            out.writeLong(budgetNanos);
            Wire.writeBytes(out, payload);
        }
    }

    record Reply(long id, String refusal, byte[] payload) implements Message {
        static final MessageType<Reply> TYPE =
                new MessageType<>(181, Reply.class, in -> new Reply(in.readLong(), in.readUTF(), Wire.readBytes(in)));

        @Override
        public void write(DataOutput out) throws IOException {
            out.writeLong(id);
            out.writeUTF(refusal);
            Wire.writeBytes(out, payload);
        }
    }

    record Resolution(
            Map<Capability, MemberService> services,
            Set<Capability> capabilities,
            Set<Capability> published,
            String advertisement) {}

    private final Resolution resolution;
    private final SwimMembership membership;
    private final Messenger messenger;
    private final Duration timeout;
    private final AtomicLong sequence = new AtomicLong();
    private final List<MemberService> started = new ArrayList<>();
    private volatile boolean accepting;
    private int active;
    private boolean closing;

    /// Resolve before binding a port. Constructors describe services, start acquires resources.
    static Resolution resolve(List<Capability> requested, boolean computeWorker) {
        if (requested.isEmpty()) return new Resolution(Map.of(), Set.of(), Set.of(), "");
        try {
            var loader = MemberService.class.getClassLoader();
            var enabled = resolve(requested, ServiceLoader.load(MemberService.class, loader));
            return describe(enabled, ServiceLoader.load(Connector.class, loader), computeWorker);
        } catch (ServiceConfigurationError | LinkageError | RuntimeException e) {
            throw new LegioException("Cannot configure member services: " + e.getMessage(), e);
        }
    }

    static Map<Capability, MemberService> resolve(List<Capability> requested, Iterable<MemberService> providers) {
        Map<Capability, List<MemberService>> available = new LinkedHashMap<>();
        for (MemberService service : providers) {
            available
                    .computeIfAbsent(service.capability(), ignored -> new ArrayList<>())
                    .add(service);
        }
        Map<Capability, MemberService> ordered = new LinkedHashMap<>();
        for (Capability capability : requested) {
            include(capability, available, ordered, new HashSet<>());
        }
        return ordered;
    }

    private static void include(
            Capability capability,
            Map<Capability, List<MemberService>> available,
            Map<Capability, MemberService> ordered,
            Set<Capability> visiting) {
        if (ordered.containsKey(capability)) return;
        if (!visiting.add(capability)) throw new IllegalArgumentException("Cyclic service dependency: " + capability);
        List<MemberService> matches = available.getOrDefault(capability, List.of());
        if (matches.size() != 1) {
            throw new IllegalArgumentException("Expected one provider of " + capability + ", found " + matches.size());
        }
        MemberService service = matches.getFirst();
        for (Capability dependency : service.requires()) include(dependency, available, ordered, visiting);
        visiting.remove(capability);
        ordered.put(capability, service);
    }

    private static String token(Capability capability) {
        return capability.name() + "@" + capability.version();
    }

    static Resolution describe(Map<Capability, MemberService> services, Iterable<Connector> connectors) {
        return describe(services, connectors, true);
    }

    private static Resolution describe(
            Map<Capability, MemberService> services, Iterable<Connector> connectors, boolean computeWorker) {
        // Keep local engines and planning connectors. Publish only services whose dependencies
        // accept work too. Resolution visits dependencies first.
        var published = new HashSet<Capability>();
        services.forEach((capability, service) -> {
            if (computeWorker || (!capability.equals(Compute.WORKER) && published.containsAll(service.requires()))) {
                published.add(capability);
            }
        });
        var capabilities = new HashSet<>(services.keySet());
        for (var connector : connectors) {
            var owner = Objects.requireNonNull(connector.service());
            if (!services.containsKey(owner)) continue;
            var capability = connector.capability();
            if (!capability.name().startsWith(owner.name() + ".") || !capabilities.add(capability)) {
                throw new IllegalArgumentException("Invalid or duplicate connector " + capability + " for " + owner);
            }
            if (published.contains(owner)) published.add(capability);
        }
        // Planning may use local connectors even if their owner accepts no incoming work.
        capabilities.removeIf(c -> services.containsKey(c) && !published.contains(c));
        if (capabilities.contains(Compute.RESULTS)) throw new IllegalArgumentException("Reserved " + Compute.RESULTS);
        if (!computeWorker && services.containsKey(Compute.WORKER)) {
            published.add(Compute.RESULTS);
        }
        // Keep callable services distinct from passive connector descriptors.
        String advertisement = published.stream()
                .map(c -> (services.containsKey(c) || c.equals(Compute.RESULTS) ? "" : "+") + token(c))
                .sorted()
                .collect(Collectors.joining(","));
        MemberRecord.checkAttribute(MemberRecord.SERVICES, advertisement);
        return new Resolution(services, Set.copyOf(capabilities), Set.copyOf(published), advertisement);
    }

    ServiceRegistry(Resolution resolution, SwimMembership membership, Messenger messenger, Duration timeout) {
        this.resolution = resolution;
        this.membership = membership;
        this.messenger = messenger;
        this.timeout = timeout;
        messenger.register(Reply.TYPE);
        messenger.register(Call.TYPE, this::serve);
    }

    void start(Clock clock, Scheduler scheduler) {
        for (var entry : resolution.services().entrySet()) {
            MemberService service = entry.getValue();
            started.add(service);
            try {
                service.start(
                        clock,
                        task -> scheduler.execute("service-" + entry.getKey().name(), task));
            } catch (RuntimeException | LinkageError e) {
                throw new LegioException("Cannot start " + entry.getKey(), e);
            }
        }
        accepting = true;
        if (!resolution.published().isEmpty()) membership.services(resolution.advertisement());
    }

    @Override
    public List<Target> targets(Capability capability) {
        return targets(capability, Set.of());
    }

    boolean supports(Set<Capability> requirements) {
        return accepting
                && !membership.inMaintenance()
                && resolution.capabilities().containsAll(requirements);
    }

    @Override
    public List<Target> targets(Capability capability, Set<Capability> requirements) {
        if (!accepting) return List.of();
        String expected = token(capability);
        var required = requirements.stream().map(ServiceRegistry::token).toList();
        return membership.records().stream()
                .filter(r -> eligible(r, expected, required))
                .map(r -> new Target(r.uuid(), r.generation(), capability))
                .toList();
    }

    @Override
    public boolean eligible(Target target, Set<Capability> requirements) {
        if (!accepting) return false;
        var required = requirements.stream().map(ServiceRegistry::token).toList();
        return peer(target, required) != null;
    }

    private MemberRecord peer(Target target, List<String> required) {
        var record = membership.recordOf(target.uuid()).orElse(null);
        if (record == null || record.generation() != target.generation()) return null;
        return eligible(record, token(target.capability()), required) ? record : null;
    }

    private boolean eligible(MemberRecord record, String expected, List<String> required) {
        if (record.uuid().equals(membership.self().uuid()) && membership.inMaintenance()) return false;
        String value = record.attributes().get(MemberRecord.SERVICES);
        if (record.state() != MemberState.ALIVE
                || value == null
                || record.attributes().containsKey(MemberRecord.MAINTENANCE)) return false;
        var advertised = Arrays.asList(value.split(","));
        if (!advertised.contains(expected)) return false;
        for (var name : required) {
            if (!advertised.contains(name) && !advertised.contains("+" + name)) return false;
        }
        return true;
    }

    @Override
    public CompletableFuture<byte[]> request(Target target, String operation, byte[] payload) {
        if (!accepting || membership.inMaintenance())
            return CompletableFuture.failedFuture(new Refused("Member not accepting calls"));
        Objects.requireNonNull(payload);
        if (!valid(operation, payload))
            return CompletableFuture.failedFuture(new Refused("Invalid operation or payload size"));
        MemberRecord peer = peer(target, List.of());
        if (peer == null) return CompletableFuture.failedFuture(new Refused("Unavailable or stale target " + target));
        long id = sequence.incrementAndGet();
        var call = new Call(target, id, operation, timeout.toNanos(), payload);
        return messenger.request(peer.member().address(), call, timeout).thenApply(answer -> {
            if (!(answer instanceof Reply reply) || reply.id() != id) {
                throw new LegioException("Service call outcome unknown for " + target);
            }
            if (!reply.refusal().isEmpty()) throw new Refused(reply.refusal());
            return Objects.requireNonNull(reply.payload());
        });
    }

    private boolean valid(String operation, byte[] payload) {
        return operation != null
                && !operation.isBlank()
                && operation.length() <= 128
                && payload != null
                && payload.length <= messenger.maxItemBytes();
    }

    private Message serve(Call call) {
        Target target = call.target();
        Capability endpoint = target.capability();
        MemberService service = resolution.services().get(endpoint.equals(Compute.RESULTS) ? Compute.WORKER : endpoint);
        if (!target.uuid().equals(membership.self().uuid())
                || target.generation() != membership.generation(target.uuid())) {
            return new Reply(call.id(), "Stale member generation", null);
        }
        if (service == null || !resolution.published().contains(target.capability()))
            return new Reply(call.id(), "Unsupported capability " + target.capability(), null);
        if (!valid(call.operation(), call.payload()) || call.budgetNanos() <= 0) {
            return new Reply(call.id(), "Invalid service request", null);
        }
        synchronized (this) {
            if (!accepting || membership.inMaintenance()) return new Reply(call.id(), "Member unavailable", null);
            active++;
        }
        try {
            Duration budget = Duration.ofNanos(Math.min(timeout.toNanos(), call.budgetNanos()));
            byte[] result =
                    service.handle(new MemberService.Request(call.id(), call.operation(), budget, call.payload()));
            if (result == null || result.length > messenger.maxItemBytes()) return new Failure("Invalid service reply");
            return new Reply(call.id(), "", result);
        } catch (RuntimeException e) {
            LOG.log(System.Logger.Level.WARNING, "Service operation failed for " + target.capability(), e);
            return new Failure("Service operation failed");
        } finally {
            finished();
        }
    }

    boolean busy() {
        synchronized (this) {
            if (active != 0) return true;
        }
        // Never run extension code while holding the admission lock.
        return started.stream().anyMatch(MemberService::busy);
    }

    synchronized void drain() {
        accepting = false;
    }

    // Never close a provider under an active handler, even if the transport drain timed out.
    void close() {
        synchronized (this) {
            if (closing) return;
            accepting = false;
            closing = true;
            if (active != 0) return;
        }
        release();
    }

    private void finished() {
        synchronized (this) {
            active--;
            if (!closing || active != 0) return;
        }
        release();
    }

    private void release() {
        for (MemberService service : started.reversed()) {
            try {
                service.close();
            } catch (RuntimeException | LinkageError e) {
                LOG.log(System.Logger.Level.WARNING, "Cannot close member service", e);
            }
        }
    }
}
