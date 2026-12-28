package io.fginc.legio.examples.rostra;

import io.fginc.legio.LegioConfig;
import io.fginc.legio.LegioNode;
import io.fginc.legio.Redundancy;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.function.Function;

/// Three local members for the guided demo or one LAN member per process.
final class Agora implements AutoCloseable {
    private static final List<String> NAMES = List.of("A", "B", "C");
    private final String cluster = "rostra-" + UUID.randomUUID();
    private final String secret = UUID.randomUUID().toString();
    private final ReentrantReadWriteLock lifecycle = new ReentrantReadWriteLock(true);
    private final List<Seat> members = new ArrayList<>();

    record Seat(String id, LegioNode node, Forum forum) {}

    record Member(String id, String host, int port, boolean online) {}

    private final boolean lan;

    boolean lan() {
        return lan;
    }

    Agora() {
        this(null);
    }

    Agora(LegioConfig network) {
        lan = network != null;
        if (lan) {
            LegioNode node = LegioNode.start(network);
            members.add(new Seat(node.localMember().uuid(), node, new Forum(node)));
            return;
        }
        try {
            for (String id : NAMES) start(id);
            settle();
        } catch (RuntimeException error) {
            close();
            throw error;
        }
    }

    private void start(String id) {
        var config = LegioConfig.builder()
                .service(io.fginc.legio.dataset.api.Datasets.SERVICE)
                .service(io.fginc.legio.files.api.LegioFiles.SERVICE)
                .clusterName(cluster)
                .clusterSecret(secret)
                .nodeId("rostra-" + id)
                .bindAddress("127.0.0.1")
                .publicAddress("127.0.0.1")
                .port(ThreadLocalRandom.current().nextInt(16000, 30000))
                .portAutoIncrement(true)
                .multicast(false)
                .persistIdentity(false)
                .banner(false)
                .partitionCount(31)
                .backupCount(1)
                .joinWait(Duration.ofMillis(300));
        for (Seat seat : members)
            config.seeds("127.0.0.1:" + seat.node().localMember().port());
        LegioNode member = LegioNode.start(config.build());
        members.add(new Seat(id, member, new Forum(member)));
    }

    private void settle() {
        long end = System.nanoTime() + Duration.ofSeconds(25).toNanos();
        while (members.stream()
                .anyMatch(s -> s.node().members().size() != members.size()
                        || !s.node().isReady()
                        || s.node().info().redundancy() != Redundancy.SAFE)) {
            if (System.nanoTime() > end) throw new IllegalStateException("Réplication en cours.");
            try {
                Thread.sleep(100);
            } catch (InterruptedException stopped) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException(stopped);
            }
        }
    }

    // Serialize changes in membership, but allow requests on different members concurrently.
    void power(String id, boolean online) {
        if (lan) throw new IllegalArgumentException("En mode LAN, chaque poste gère son propre nœud.");
        if (!NAMES.contains(id)) throw new IllegalArgumentException("Nœud inconnu.");
        lifecycle.writeLock().lock();
        try {
            var current = find(id);
            if (online && current == null) {
                start(id);
            } else if (!online && current != null) {
                if (members.size() < 3) throw new IllegalArgumentException("Garde au moins deux nœuds en ligne.");
                settle();
                members.remove(current);
                current.node().shutdown();
            }
            settle();
        } finally {
            lifecycle.writeLock().unlock();
        }
    }

    private Seat find(String id) {
        return members.stream().filter(s -> s.id().equals(id)).findFirst().orElse(null);
    }

    <T> T use(String preferred, Function<Seat, T> action) {
        lifecycle.readLock().lock();
        try {
            Seat member = find(preferred);
            return action.apply(member == null ? members.getFirst() : member);
        } finally {
            lifecycle.readLock().unlock();
        }
    }

    // Called while holding the read lock.
    List<Member> topology() {
        if (lan) {
            return members.getFirst().node().members().stream()
                    .map(m -> new Member(m.uuid(), m.host(), m.port(), true))
                    .toList();
        }
        return NAMES.stream()
                .map(id -> {
                    Seat seat = find(id);
                    return seat == null
                            ? new Member(id, "127.0.0.1", 0, false)
                            : new Member(
                                    id,
                                    "127.0.0.1",
                                    seat.node().localMember().port(),
                                    seat.node().isReady());
                })
                .toList();
    }

    @Override
    public void close() {
        lifecycle.writeLock().lock();
        try {
            while (!members.isEmpty()) members.removeLast().node().shutdown();
        } finally {
            lifecycle.writeLock().unlock();
        }
    }
}
