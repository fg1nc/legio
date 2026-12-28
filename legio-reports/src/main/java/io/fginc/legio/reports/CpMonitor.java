package io.fginc.legio.reports;

import io.fginc.legio.CpSnapshot;
import io.fginc.legio.CpSnapshot.Group;
import io.fginc.legio.Member;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import java.util.TreeMap;
import java.util.function.BiConsumer;

/// Resolve a group using only the highest observed term. Prefer the leader's own report
/// to a follower's hint. The individual views are retained for diagnosing disagreements.
final class CpMonitor {
    private record Election(long term, String leader) {}

    private final Map<String, Election> previous = new HashMap<>();

    String record(CpSnapshot snapshot, BiConsumer<String, String> event) {
        var groups = new TreeMap<String, Map<String, Group>>();
        for (var sample : snapshot.samples()) {
            for (var group : sample.groups()) {
                groups.computeIfAbsent(group.info().name(), k -> new TreeMap<>())
                        .put(sample.uuid(), group);
            }
        }
        var json = new Json()
                .object()
                .field("sources", snapshot.sources())
                .field("received", snapshot.samples().size())
                .name("groups")
                .array();
        groups.forEach((name, views) -> {
            json.object().field("name", name);
            Group best = resolve(views);
            json.field("observed", best != null);
            if (best != null) {
                var info = best.info();
                var leader = info.leader();
                var next = new Election(info.term(), leader == null ? null : leader.uuid());
                var old = previous.get(name);
                // A missing voter can expose an older term. Do not invent a backwards election.
                if (old == null || next.term() >= old.term()) {
                    if (old != null) {
                        if (next.term() != old.term())
                            event.accept("Raft · Mandat", name + " · " + old.term() + " → " + next.term());
                        if (!Objects.equals(next.leader(), old.leader()))
                            event.accept(
                                    "Raft · Leader", name + " · " + label(old.leader()) + " → " + label(next.leader()));
                    }
                    previous.put(name, next);
                }
                json.field("term", info.term())
                        .field("leader", next.leader())
                        .field("contact", best.contact().name())
                        .field("held", best.held())
                        .name("locks")
                        .array();
                for (var lock : best.locks())
                    json.object()
                            .field("name", lock.name())
                            .field("holds", lock.holds())
                            .field("waiting", lock.waiting())
                            .end();
                json.end();
            }
            // Keep the voter list of a failed or non-voting observer even when no healthy voter replied.
            var membership = best == null ? views.values().iterator().next() : best;
            json.name("voters").array();
            for (Member m : membership.info().members()) {
                Group own = views.get(m.uuid());
                json.object().field("uuid", m.uuid()).field("address", m.host() + ":" + m.port());
                if (own != null) {
                    var g = own.info();
                    json.field("role", g.role())
                            .field("term", g.term())
                            .field(
                                    "leader",
                                    g.leader() == null ? null : g.leader().uuid())
                            .field("commit", g.commitIndex())
                            .field("applied", g.appliedIndex());
                }
                json.end();
            }
            json.end().end();
        });
        return json.end().end().toString();
    }

    private static String label(String id) {
        return id == null ? "aucun leader observé" : id;
    }

    private static Group resolve(Map<String, Group> views) {
        Group best = null;
        for (var group : views.values()) {
            var info = group.info();
            if (info.role().equals("NONE") || info.role().equals("FAILED")) continue;
            if (best == null
                    || info.term() > best.info().term()
                    || (info.term() == best.info().term()
                            && (info.leading() || (best.info().leader() == null && info.leader() != null))))
                best = group;
        }
        return best;
    }
}
