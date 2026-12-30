package io.fginc.legio;

import io.fginc.legio.api.DistributedObjects;
import io.fginc.legio.api.LegioException;
import io.fginc.legio.api.Observation;
import io.fginc.legio.internal.data.Maps;
import io.fginc.legio.spi.ObjectFamily;
import io.fginc.legio.spi.ServiceScheduler;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.function.Supplier;

/** The objects of the cluster as this member reaches them, from the families of every module. */
final class MemberObjects implements DistributedObjects {
    private static final System.Logger LOG = System.getLogger(MemberObjects.class.getName());

    private final TreeMap<String, ObjectFamily> families = new TreeMap<>();
    private final ServiceScheduler scheduler;
    private final Supplier<Observation.Target> observer;

    MemberObjects(
            List<ObjectFamily> families,
            ServiceScheduler scheduler,
            Supplier<Observation.Target> observer) {
        this.scheduler = scheduler;
        this.observer = observer;
        for (ObjectFamily family : families)
            if (this.families.put(family.type(), family) != null)
                throw new IllegalStateException("Two modules keep objects of type " + family.type());
    }

    private ObjectFamily family(String type) {
        ObjectFamily family = families.get(type);
        if (family == null)
            throw new IllegalArgumentException(
                    "This cluster has no objects of type " + type + ", only " + families.keySet());
        return family;
    }

    @Override
    public Inventory list() {
        return list(List.copyOf(families.values()));
    }

    @Override
    public Inventory list(String type) {
        return list(List.of(family(type)));
    }

    /** Asks every family at once: one that waits for an answer does not delay the others. */
    private Inventory list(List<ObjectFamily> asked) {
        List<CompletableFuture<ObjectFamily.Inventory>> answers = new ArrayList<>();
        for (ObjectFamily family : asked) {
            var answer = new CompletableFuture<ObjectFamily.Inventory>();
            answers.add(answer);
            scheduler.execute("objects", () -> {
                try {
                    answer.complete(family.inventory());
                } catch (LegioException unavailable) {
                    LOG.log(
                            System.Logger.Level.WARNING,
                            "No inventory of type " + family.type() + ": " + unavailable.getMessage());
                    answer.complete(new ObjectFamily.Inventory(false, List.of()));
                } catch (RuntimeException | Error failure) {
                    answer.completeExceptionally(failure);
                }
            });
        }
        boolean complete = true;
        List<Ref> objects = new ArrayList<>();
        for (int i = 0; i < asked.size(); i++) {
            String type = asked.get(i).type();
            var inventory = await(scheduler, answers.get(i));
            complete &= inventory.complete();
            inventory.names().stream()
                    .filter(name -> !reserved(name))
                    .sorted(Comparator.naturalOrder())
                    .map(name -> new Ref(type, name))
                    .forEach(objects::add);
        }
        return new Inventory(complete, objects);
    }

    private static <T> T await(ServiceScheduler scheduler, CompletableFuture<T> answer) {
        try {
            return scheduler.await(answer);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new LegioException("Interrupted while listing the objects", e);
        } catch (ExecutionException e) {
            throw new LegioException("Cannot list the objects", e.getCause());
        }
    }

    @Override
    public Statistics statistics(String type, String name) {
        ObjectFamily family = family(type);
        application(name);
        return new Statistics(new Ref(type, name), observer.get(), family.cluster(name), family.local(name));
    }

    @Override
    public boolean destroy(String type, String name) {
        ObjectFamily family = family(type);
        application(name);
        boolean existed = family.destroy(name);
        if (existed) LOG.log(System.Logger.Level.INFO, "Destroyed the " + type + " " + name);
        return existed;
    }

    private static void application(String name) {
        if (reserved(name)) throw new IllegalArgumentException("Reserved name: " + name);
    }

    private static boolean reserved(String name) {
        return name.startsWith(LegioConfig.RESERVED_MAP_PREFIX);
    }

    /** The partitioned maps. Their measures are those of {@link MapStats}. */
    record MapFamily(LegioNode node, Maps maps, ServiceScheduler scheduler) implements ObjectFamily {
        @Override
        public String type() {
            return MAP;
        }

        @Override
        public Inventory inventory() {
            ClusterInfo info = MemberObjects.await(scheduler, node.clusterInfo());
            return new Inventory(
                    info.complete(), info.maps().stream().map(MapInfo::name).toList());
        }

        @Override
        public Map<String, Long> cluster(String name) {
            return measures(maps.stats(name));
        }

        @Override
        public Map<String, Long> local(String name) {
            return measures(maps.localStats(name));
        }

        private static Map<String, Long> measures(MapStats stats) {
            Map<String, Long> measures = new TreeMap<>();
            measures.put("entries", stats.entries());
            measures.put("backup-entries", stats.backupEntries());
            measures.put("memory-bytes", stats.memoryBytes());
            measures.put("hits", stats.hits());
            measures.put("misses", stats.misses());
            measures.put("puts", stats.puts());
            measures.put("removals", stats.removals());
            measures.put("expirations", stats.expirations());
            measures.put("evictions", stats.evictions());
            measures.put("processor-runs", stats.processorRuns());
            measures.put("events", stats.events());
            measures.put("listeners", stats.listeners());
            measures.put("pending-store-writes", stats.pendingStoreWrites());
            return measures;
        }

        @Override
        public boolean destroy(String name) {
            return maps.destroy(name, new byte[0], true);
        }
    }
}
