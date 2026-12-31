package io.fginc.legio.console;

import io.fginc.legio.ClusterInfo;
import io.fginc.legio.ClusterState;
import io.fginc.legio.LegioNode;
import io.fginc.legio.Member;
import io.fginc.legio.MemberInfo;
import io.fginc.legio.Redundancy;
import io.fginc.legio.ReplicaState;
import io.fginc.legio.reports.Json;
import java.io.IOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.function.LongSupplier;

/**
 * One plan per web console. A POST from the confirming page advances at most one mutating command.
 * No timer, GET or browser reload can send a command. An uncertain result ends the plan and leaves
 * the server under manual control. Never retry a restart or silently undo a maintenance marker.
 */
final class RollingRestart {
    enum Phase {
        IDLE,
        PLAN,
        DRAIN,
        WAIT_READY,
        WAIT_RETURN,
        VERIFY,
        PAUSED,
        DONE
    }

    record Target(Member member, long generation, String origin) {
        String key() {
            return member.uuid() + "@" + generation;
        }
    }

    interface Cluster {
        ClusterInfo snapshot() throws Exception;

        String call(Target target, String action) throws IOException, InterruptedException;
    }

    private final Cluster cluster;
    private final LongSupplier nanos;
    private final List<Target> targets = new ArrayList<>();
    private Phase phase = Phase.IDLE;
    private int index;
    private String id = "";
    private String ticket;
    private String detail = "";
    private long phaseSince, lastStep, firstSafe;
    private long returningGeneration;
    private boolean stable;

    RollingRestart(LegioNode legio, MaintenanceClient maintenance) {
        this(
                new Cluster() {
                    @Override
                    public ClusterInfo snapshot() throws Exception {
                        ClusterInfo info = legio.clusterInfo().get(8, TimeUnit.SECONDS);
                        require(
                                legio.isReady() && legio.clusterState() == ClusterState.ACTIVE,
                                "Le cluster doit être actif.");
                        require(
                                legio.cp().groups().stream()
                                        .allMatch(g -> g.members().isEmpty()),
                                "Le cluster contient des votants Raft. Le redémarrage progressif est refusé.");
                        return info;
                    }

                    @Override
                    public String call(Target target, String action) throws IOException, InterruptedException {
                        return maintenance.call(
                                target.member().uuid(), target.generation(), target.origin(), action, null, false);
                    }
                },
                System::nanoTime);
    }

    RollingRestart(Cluster cluster, LongSupplier nanos) {
        this.cluster = cluster;
        this.nanos = nanos;
    }

    private static void require(boolean valid, String reason) {
        if (!valid) throw new IllegalArgumentException(reason);
    }

    private void enter(Phase next, String message) {
        phase = next;
        detail = message;
        phaseSince = nanos.getAsLong();
    }

    private boolean active() {
        return switch (phase) {
            case DRAIN, WAIT_READY, WAIT_RETURN, VERIFY -> true;
            default -> false;
        };
    }

    private void expire() {
        long now = nanos.getAsLong();
        if (phase == Phase.PLAN && now - phaseSince >= Duration.ofMinutes(1).toNanos())
            enter(Phase.PAUSED, "Plan expiré. Préparez un nouveau plan.");
        if (!active()) return;
        if (now - lastStep >= Duration.ofSeconds(15).toNanos())
            enter(Phase.PAUSED, "Le suivi de la page a été interrompu.");
        else if (now - phaseSince >= Duration.ofMinutes(5).toNanos())
            enter(Phase.PAUSED, "Le délai de cinq minutes pour cette étape est dépassé.");
    }

    synchronized Json status() {
        return report(false);
    }

    private Json report(boolean driver) {
        expire();
        var result = new Json()
                .object()
                .field("id", id)
                .field("ticket", driver && active() ? ticket : null)
                .field("phase", phase.name())
                .field("active", active())
                .field("completed", index)
                .field("detail", detail)
                .name("servers")
                .array();
        for (Target t : targets) {
            result.object()
                    .field("uuid", t.member().uuid())
                    .field("address", t.member().address().toString())
                    .field("generation", Long.toString(t.generation()))
                    .end();
        }
        return result.end().end();
    }

    synchronized Json command(String action, String expected, String suppliedTicket) {
        require(action != null, "Commande absente.");
        expire();
        if ("plan".equals(action)) {
            require(!active(), "Une séquence est déjà en cours.");
        } else {
            require(!id.isEmpty() && id.equals(expected), "Ce plan a été remplacé.");
            switch (action) {
                case "start" -> require(phase == Phase.PLAN, "Préparez un nouveau plan avant de confirmer.");
                case "pause" -> require(active(), "Ce plan n’est plus actif.");
                case "advance" ->
                    require(
                            active() && ticket != null && ticket.equals(suppliedTicket),
                            "Cette étape est expirée ou a déjà été exécutée.");
                default -> throw new IllegalArgumentException("Commande inconnue.");
            }
        }
        try {
            switch (action) {
                case "plan" -> plan();
                case "start" -> {
                    lastStep = nanos.getAsLong();
                    enter(Phase.DRAIN, "Contrôle avant évacuation");
                }
                case "pause" -> enter(Phase.PAUSED, "Interruption demandée par l’opérateur.");
                case "advance" -> {
                    advance();
                    lastStep = nanos.getAsLong();
                }
            }
        } catch (IllegalArgumentException e) {
            enter(Phase.PAUSED, e.getMessage());
        } catch (Exception e) {
            if (e instanceof InterruptedException) Thread.currentThread().interrupt();
            // The body of a failed HTTP request may contain deployment-specific or sensitive details.
            enter(Phase.PAUSED, "Confirmation indisponible. Vérifiez le serveur et les droits de maintenance.");
        }
        // A replay of this request cannot drive the next step. GET never discloses a ticket.
        ticket = active() ? UUID.randomUUID().toString() : null;
        return report(true);
    }

    private void plan() throws Exception {
        index = 0;
        targets.clear();
        id = UUID.randomUUID().toString();
        ClusterInfo info = cluster.snapshot();
        require(info.localMember().lite(), "Utilisez une console lite.");
        require(safe(info), "Attendez la fin des transferts et un état SAFE confirmé.");
        for (MemberInfo m : info.dataMembers()) {
            require(m.state() == MemberInfo.State.ALIVE, "Un serveur est absent ou suspect.");
            String url = m.attributes().get("http.url");
            require(
                    url != null && supervised(m),
                    "Chaque membre de données doit être un serveur lancé avec --supervise.");
            require(!maintenance(m), "Un serveur est déjà en maintenance.");
            targets.add(new Target(m.member(), m.generation(), url));
        }
        require(targets.size() > info.backupCount() + 1, "Trop peu de serveurs pour évacuer un membre.");
        // Check every approved URL and credential before the first drain, including later targets.
        for (Target t : targets) checkStatus(t, "ACTIVE");
        enter(Phase.PLAN, "Vérifiez l’ordre des serveurs avant de confirmer.");
    }

    private static boolean supervised(MemberInfo m) {
        return "Server".equals(m.attributes().get("legio.type"))
                && "true".equals(m.attributes().get("legio.supervised"));
    }

    private static boolean maintenance(MemberInfo m) {
        return m.attributes().containsKey("legio.maintenance");
    }

    private static boolean safe(ClusterInfo info) {
        return info.complete()
                && info.redundancy() == Redundancy.SAFE
                && info.migrations().isEmpty()
                && info.reservedMembers().isEmpty()
                && !info.placement().degraded()
                && info.quorums().stream().allMatch(q -> q.present())
                && info.partitions().size() == info.partitionCount()
                && info.partitions().stream()
                        .allMatch(p -> p.replicas().size() == info.backupCount() + 1
                                && p.copies().size() == p.replicas().size()
                                && p.replicas().stream()
                                        .allMatch(m -> p.copies().get(m) == ReplicaState.ACTIVE));
    }

    private void checkStatus(Target t, String expected) throws IOException, InterruptedException {
        String status = cluster.call(t, null);
        require(
                status.startsWith(t.member().uuid() + " " + t.generation() + " " + expected + " "),
                "L’identité, la génération ou l’état annoncé par le serveur a changé.");
    }

    /** Pin every data member, including those already restarted. Only the current target may leave. */
    private MemberInfo checkRoster(ClusterInfo info) {
        var peers = new java.util.HashMap<String, MemberInfo>();
        for (MemberInfo peer : info.dataMembers()) peers.put(peer.member().uuid(), peer);
        MemberInfo current = null;
        for (Target t : targets) {
            MemberInfo m = peers.remove(t.member().uuid());
            if (t.equals(targets.get(index))) {
                current = m;
                if (phase == Phase.WAIT_RETURN) continue;
            }
            require(
                    m != null
                            && m.state() == MemberInfo.State.ALIVE
                            && m.storage().isPresent(),
                    "Un serveur manque ou ne répond plus.");
            require(
                    t.member().equals(m.member())
                            && t.generation() == m.generation()
                            && supervised(m)
                            && t.origin().equals(m.attributes().get("http.url")),
                    "Identité, adresse ou génération inattendue.");
            require(!maintenance(m) || (current == m && phase != Phase.DRAIN), "Un autre retrait est en cours.");
        }
        require(peers.isEmpty(), "La composition du cluster a changé.");
        return current;
    }

    private void advance() throws Exception {
        ClusterInfo info = cluster.snapshot();
        expire();
        if (!active()) return;
        Target t = targets.get(index);
        MemberInfo m = checkRoster(info);
        switch (phase) {
            case DRAIN -> {
                require(safe(info), "Les copies du cluster ne sont plus confirmées.");
                checkStatus(t, "ACTIVE");
                if (!send(t, "start")) return;
                enter(Phase.WAIT_READY, "Évacuation des données");
            }
            case WAIT_READY -> {
                String report = m.attributes().getOrDefault("legio.maintenance", "");
                if (report.isEmpty() || report.startsWith("DRAINING|")) return;
                require(report.startsWith("READY|"), "Évacuation bloquée. Consultez la fiche du serveur.");
                EmbeddedClient.requireReady(m.attributes(), "restart", System.currentTimeMillis());
                require(safe(info), "Les copies ne sont pas confirmées après évacuation.");
                checkStatus(t, "READY");
                if (!send(t, "restart")) return;
                returningGeneration = 0;
                enter(Phase.WAIT_RETURN, "Attente de la nouvelle JVM");
            }
            case WAIT_RETURN -> {
                if (m == null || m.generation() == t.generation()) {
                    require(returningGeneration == 0, "La nouvelle JVM a disparu.");
                    return;
                }
                require(
                        m.member().equals(t.member())
                                && m.generation() > t.generation()
                                && (returningGeneration == 0 || returningGeneration == m.generation()),
                        "Génération ou adresse imprévue au redémarrage.");
                returningGeneration = m.generation();
                require(m.state() == MemberInfo.State.ALIVE, "La nouvelle JVM ne répond pas.");
                // The server publishes the API address only after it has joined.
                String url = m.attributes().get("http.url");
                if (url == null) return;
                require(
                        supervised(m)
                                && t.origin().equals(url)
                                && m.attributes()
                                        .getOrDefault("legio.maintenance", "")
                                        .startsWith("BLOCKED|"),
                        "Le serveur n’est pas revenu en maintenance à l’adresse prévue.");
                Target next = new Target(m.member(), m.generation(), url);
                checkStatus(next, "BLOCKED");
                if (!send(next, "resume")) return;
                targets.set(index, next);
                stable = false;
                enter(Phase.VERIFY, "Réintégration et contrôle des copies");
            }
            case VERIFY -> {
                if (maintenance(m) || !safe(info)) {
                    stable = false;
                    return;
                }
                if (!stable) {
                    firstSafe = nanos.getAsLong();
                    stable = true;
                    return;
                }
                // File copy risk is sampled every two seconds on the primaries.
                if (nanos.getAsLong() - firstSafe < Duration.ofSeconds(2).toNanos()) return;
                checkStatus(t, "ACTIVE");
                expire();
                if (!active()) return;
                if (++index == targets.size()) enter(Phase.DONE, "Tous les serveurs ont été réintégrés.");
                else enter(Phase.DRAIN, "Contrôle avant évacuation");
            }
            default -> throw new IllegalStateException();
        }
    }

    private boolean send(Target target, String action) throws IOException, InterruptedException {
        expire();
        if (!active()) return false;
        String answer = cluster.call(target, action);
        expire();
        if (!active()) return false;
        require(
                switch (action) {
                    case "restart" -> "restart".equals(answer.strip());
                    case "start", "resume" ->
                        answer.startsWith(target.member().uuid() + " " + target.generation()
                                + ("start".equals(action) ? " DRAINING " : " ACTIVE "));
                    default -> false;
                },
                "Réponse inattendue du serveur. Vérifiez le résultat dans sa fiche.");
        return true;
    }
}
