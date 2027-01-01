package io.fginc.legio.internal.node;

import io.fginc.legio.LegioConfig;
import io.fginc.legio.Member;
import io.fginc.legio.api.Consistency;
import io.fginc.legio.engine.EngineHost;
import io.fginc.legio.engine.EngineHost.KeyValue;
import io.fginc.legio.internal.cluster.ClusterView;
import io.fginc.legio.internal.cluster.MembershipListener;
import io.fginc.legio.internal.cluster.SwimMembership;
import io.fginc.legio.internal.data.MapOperation;
import io.fginc.legio.internal.data.MapService;
import io.fginc.legio.internal.data.Maps;
import io.fginc.legio.internal.partition.PartitionService;
import io.fginc.legio.internal.serial.DefaultSerializer;
import io.fginc.legio.spi.Clock;
import io.fginc.legio.spi.MemberService;
import io.fginc.legio.spi.ServiceDirectory;
import io.fginc.legio.spi.ServiceDirectory.Capability;
import io.fginc.legio.spi.ServiceScheduler;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.function.LongSupplier;
import java.util.stream.Collectors;

/// Adapts the member to the engine contracts without exposing its stores or transport.
record EngineBindings(
        LegioConfig config,
        io.fginc.legio.engine.Consensus registry,
        SwimMembership membership,
        PartitionService partitions,
        MapService maps,
        ServiceRegistry services,
        Clock clock,
        ServiceScheduler scheduler,
        int maxItemBytes,
        LongSupplier random)
        implements EngineHost.PartitionService {

    Map<Capability, EngineHost.Engine> bind(Map<Capability, MemberService> enabled) {
        Map<Capability, EngineHost.Engine> engines = new HashMap<>();
        enabled.forEach((capability, service) -> {
            if (service instanceof EngineHost.Provider provider) {
                var host = new EngineHost(
                        new EngineHost.Settings(
                                config.taskConcurrency(),
                                config.operationTimeout(),
                                config.callTimeout(),
                                config.probeInterval(),
                                config.options(),
                                map -> config.mapConfig(map).encrypted(),
                                this::persistenceGap),
                        clock,
                        scheduler,
                        new Peers(capability),
                        this,
                        new Reads(capability),
                        new Reserved(capability.controlPrefix()),
                        Optional.ofNullable(registry)
                                .map(cp -> cp.registry(capability.name() + "@" + capability.version())),
                        new DefaultSerializer(List.of(), Map.of(), false),
                        services,
                        maxItemBytes,
                        random);
                engines.put(
                        capability,
                        provider.bind(
                                host,
                                provider.requires().stream().map(engines::get).toList()));
                membership.addListener(new MembershipListener() {
                    @Override
                    public void viewChanged(ClusterView previous, ClusterView view) {
                        provider.viewChanged();
                    }

                    @Override
                    public void memberRestarted(Member member) {
                        provider.memberRestarted(member);
                    }
                });
            }
        });
        return engines;
    }

    private Optional<String> persistenceGap(String map) {
        var settings = config.mapConfig(map);
        String gap = null;
        if (membership.self().lite()) gap = "a lite member keeps nothing on disk";
        else if (!config.persistent(map)) gap = "map '" + map + "' is not persistent";
        else if (config.persistenceSync() != LegioConfig.PersistenceSync.ALWAYS) gap = "persistenceSync is not ALWAYS";
        else if (config.backupCount() < 1) gap = "backupCount is 0";
        else if (settings.maxSize() > 0
                || settings.timeToLive().isPositive()
                || settings.maxIdle().isPositive()) gap = "map '" + map + "' expires or evicts entries";
        else if (settings.encrypted()) gap = "map '" + map + "' is encrypted";
        else if (settings.store() != null) gap = "map '" + map + "' has an external store";
        return Optional.ofNullable(gap);
    }

    private final class Peers implements EngineHost.Membership {
        private final Capability capability;

        Peers(Capability capability) {
            this.capability = capability;
        }

        @Override
        public Member self() {
            return membership.self();
        }

        @Override
        public long generation(String uuid) {
            return membership.generation(uuid);
        }

        @Override
        public boolean joined() {
            return membership.joined();
        }

        @Override
        public boolean inMaintenance() {
            return membership.inMaintenance();
        }

        @Override
        public EngineHost.ClusterView view() {
            var view = membership.view();
            return new EngineHost.ClusterView(view.members(), view.maintenance(), workers(view, Set.of()));
        }

        @Override
        public List<Member> workers(Set<Capability> requirements) {
            return workers(membership.view(), requirements);
        }

        private List<Member> workers(ClusterView view, Set<Capability> requirements) {
            var ready = services.targets(capability, requirements).stream()
                    .filter(t -> t.generation() == membership.generation(t.uuid()))
                    .map(ServiceDirectory.Target::uuid)
                    .collect(Collectors.toSet());
            return view.members().stream().filter(m -> ready.contains(m.uuid())).toList();
        }

        @Override
        public boolean supports(Set<Capability> requirements) {
            return services.supports(requirements);
        }
    }

    @Override
    public int partitionOf(byte[] key) {
        return partitions.partitionOf(key);
    }

    @Override
    public int partitionCount() {
        return partitions.partitionCount();
    }

    @Override
    public boolean isPrimary(int p) {
        return partitions.isPrimary(p);
    }

    @Override
    public void awaitReady(int p) {
        partitions.awaitReady(p);
    }

    @Override
    public Member primary(int p) {
        return partitions.table().primary(p);
    }

    private static KeyValue pair(Maps.KeyValue entry) {
        return new KeyValue(entry.key(), entry.value());
    }

    private final class Reads implements EngineHost.LocalPartitions {
        private final String prefix;

        Reads(Capability capability) {
            prefix = capability.controlPrefix();
        }

        private void check(String map) {
            if (map.startsWith(LegioConfig.RESERVED_MAP_PREFIX) && !map.startsWith(prefix))
                throw new IllegalArgumentException("Reserved map");
        }

        @Override
        public List<KeyValue> entries(String map, int p) {
            check(map);
            if (isPrimary(p)) {
                awaitReady(p);
                var entries = maps.primaryEntries(map, p);
                return entries == null
                        ? null
                        : entries.stream().map(EngineBindings::pair).toList();
            }
            List<KeyValue> result = new ArrayList<>();
            return scan(map, p, result::addAll) ? result : null;
        }

        @Override
        public List<KeyValue> entries(String map, int p, List<byte[]> keys) {
            check(map);
            if (isPrimary(p)) {
                awaitReady(p);
                var entries = maps.primaryEntries(map, p, keys);
                return entries == null
                        ? null
                        : entries.stream().map(EngineBindings::pair).toList();
            }
            Set<ByteBuffer> wanted = new HashSet<>();
            keys.forEach(key -> wanted.add(ByteBuffer.wrap(key)));
            List<KeyValue> result = new ArrayList<>();
            boolean whole = scan(
                    map,
                    p,
                    page -> page.stream()
                            .filter(e -> wanted.contains(ByteBuffer.wrap(e.key())))
                            .forEach(result::add));
            return whole ? result : null;
        }

        @Override
        public boolean versions(
                String map, int p, java.util.function.Consumer<io.fginc.legio.spi.EntryVersion> visitor) {
            check(map);
            return isPrimary(p) && maps.primaryVersions(map, p, visitor);
        }

        @Override
        public boolean scan(String map, int p, java.util.function.Consumer<List<KeyValue>> consumer) {
            check(map);
            Member owner = primary(p);
            if (owner == null) return false;
            long generation = membership.generation(owner.uuid());
            Maps.Cursor cursor = new Maps.Cursor(p, null);
            do {
                var page = maps.partitionPage(map, cursor);
                if (!owner.equals(primary(p)) || generation != membership.generation(owner.uuid())) return false;
                consumer.accept(
                        page.entries().stream().map(EngineBindings::pair).toList());
                cursor = page.next();
            } while (cursor != null && cursor.partition() == p);
            return true;
        }
    }

    private final class Reserved implements EngineHost.Maps {
        private final String prefix;

        Reserved(String prefix) {
            this.prefix = prefix;
        }

        private String check(String map) {
            if (!map.startsWith(prefix) || map.indexOf('.', prefix.length()) >= 0)
                throw new IllegalArgumentException("Map outside service namespace");
            return map;
        }

        @Override
        public byte[] get(String map, byte[] key) {
            return maps.invoke(check(map), key, new MapOperation.Get()).value();
        }

        @Override
        public boolean putIfAbsent(String map, byte[] key, byte[] value) {
            return maps.invoke(check(map), key, new MapOperation.PutIfAbsent(value, 0))
                    .flag();
        }

        @Override
        public boolean replace(String map, byte[] key, byte[] expected, byte[] value) {
            return maps.invokeConditional(check(map), key, new MapOperation.ReplaceIf(expected, value))
                    .flag();
        }

        @Override
        public boolean remove(String map, byte[] key, byte[] expected) {
            return maps.invokeConditional(check(map), key, new MapOperation.RemoveIf(expected))
                    .flag();
        }

        @Override
        public void delete(String map, byte[] key) {
            maps.invoke(check(map), key, new MapOperation.Delete());
        }

        @Override
        public void deleteAll(String map, List<byte[]> keys) {
            maps.invokeAll(null, check(map), keys, new MapOperation.Delete());
        }

        @Override
        public void set(String map, byte[] key, byte[] value, boolean quorum) {
            maps.invoke(quorum ? Consistency.QUORUM : null, check(map), key, new MapOperation.Set(value, 0));
        }

        @Override
        public List<KeyValue> entries(String map) {
            return maps.entries(check(map)).stream().map(EngineBindings::pair).toList();
        }

        @Override
        public List<byte[]> keys(String map) {
            return maps.invokeOnEntries(null, check(map), new MapOperation.ContainsKey()).stream()
                    .map(Maps.KeyResult::key)
                    .toList();
        }

        @Override
        public List<byte[]> localKeys(String map) {
            return maps.localKeys(check(map));
        }
    }
}
