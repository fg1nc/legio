package io.fginc.legio.batch;

import io.fginc.legio.LegioNode;
import io.fginc.legio.Member;
import io.fginc.legio.MemberContext;
import io.fginc.legio.MemberInfo;
import io.fginc.legio.Topology;
import io.fginc.legio.api.LegioException;
import io.fginc.legio.batch.internal.BatchProvider;
import io.fginc.legio.batch.internal.DiskAnswer;
import io.fginc.legio.engine.Compute;
import io.fginc.legio.engine.EngineHost;
import io.fginc.legio.spi.ServiceDirectory.Target;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.stream.Collectors;

/// What keeps an acknowledged write when every process stops: three voters on three machines, and two
/// copies of each object, all writing to disk before they answer.
final class DiskProfile {
    /// Time for a member that just joined to answer.
    private static final Duration PATIENCE = Duration.ofSeconds(5);
    /// Time for a silent member to answer, or to leave the view, before a batch stops because of it.
    private static final Duration DOUBT = Duration.ofSeconds(30);

    private final LegioNode node;
    private final MemberContext local;
    private final EngineHost host;
    private final List<String> maps;
    private final Set<String> voters;
    /// Processes whose settings were checked.
    private final Set<Target> checked = new HashSet<>();
    /// Since when the others do not answer, in clock nanoseconds.
    private final Map<Target, Long> silent = new HashMap<>();

    /// @param maps names whose settings every member keeping copies must have
    DiskProfile(LegioNode node, List<String> maps) {
        this.node = node;
        this.maps = List.copyOf(maps);
        local = MemberContext.of(node);
        host = local.engine(BatchProvider.class).host();
        voters = Set.copyOf(local.voters());
    }

    private boolean keeps(Member member) {
        return !member.lite() || voters.contains(member.uuid());
    }

    private Target target(Member member) {
        return new Target(member.uuid(), host.membership().generation(member.uuid()), BatchProvider.SERVICE);
    }

    /// Everything this cluster lacks to keep a batch, empty when it can accept one.
    List<String> gaps() throws InterruptedException {
        var gaps = new ArrayList<String>();
        var members = node.members();
        var present = members.stream().map(Member::uuid).collect(Collectors.toSet());
        voters.stream()
                .filter(voter -> !present.contains(voter))
                .sorted()
                .forEach(voter -> gaps.add(voter + ": this voter is absent"));
        requireDistinctMachines(gaps);
        long deadline = local.clock().nanos() + PATIENCE.toNanos();
        for (Member member : members) {
            if (!keeps(member) && !computes(member)) continue;
            while (true) {
                try {
                    String gap = ask(target(member), keeps(member) ? maps : List.of());
                    if (gap != null) gaps.add(member.uuid() + ": " + gap);
                    break;
                } catch (ExecutionException unreachable) {
                    if (local.clock().nanos() - deadline >= 0) {
                        gaps.add(member.uuid() + ": " + unanswered(target(member), unreachable));
                        break;
                    }
                }
                Thread.sleep(50);
            }
        }
        return gaps;
    }

    /// Asks each process that joined since the last call. Call it after the writes and before the decision
    /// that relies on them: a member restarted with weaker settings could have confirmed one.
    /// @throws LegioException if a member present would lose its copies
    void recheck() throws InterruptedException {
        recheck(DOUBT);
    }

    /// The same for a decision that no other one follows: waits until every member present answered.
    /// @throws LegioException if a member present would lose its copies, or does not answer
    void requireKept() throws InterruptedException {
        while (!recheck(PATIENCE)) Thread.sleep(50);
    }

    /// @param doubt how long a member may stay silent
    /// @return whether every member present answered, except those in maintenance
    private boolean recheck(Duration doubt) throws InterruptedException {
        boolean answered = true;
        var view = host.membership().view();
        for (Member member : view.members()) {
            if (!keeps(member)) continue;
            var target = target(member);
            if (checked.contains(target)) continue;
            String gap;
            try {
                gap = ask(target, maps);
                if (gap == null) checked.add(target);
            } catch (ExecutionException unreachable) {
                // It may be leaving, or in maintenance: the next decision asks again.
                if (view.maintenance().contains(member.uuid())
                        || host.membership().inMaintenance()) continue;
                long now = local.clock().nanos();
                answered = false;
                gap = now - silent.computeIfAbsent(target, first -> now) < doubt.toNanos()
                        ? null
                        : unanswered(target, unreachable);
            }
            if (gap != null) {
                throw new LegioException(
                        "Nothing more is committed: " + member.uuid() + " would not keep its copies, " + gap);
            }
        }
        return answered;
    }

    private String unanswered(Target target, ExecutionException failure) {
        return host.directory().targets(BatchProvider.SERVICE).contains(target)
                ? "cannot be checked (" + failure.getCause().getMessage() + ")"
                : "Batch.COORDINATION is not enabled, or the member is in maintenance";
    }

    /// Outside of the task slots, which coordinators may all occupy.
    private String ask(Target target, List<String> names) throws InterruptedException, ExecutionException {
        var reply = host.directory()
                .request(target, DiskAnswer.OPERATION, DiskAnswer.question(names))
                .get();
        return DiskAnswer.decode(reply).gap(DiskAnswer.running());
    }

    /// Two voters or two copies on one machine are lost together.
    private void requireDistinctMachines(List<String> gaps) {
        var owners = new HashMap<Topology, String>();
        var storage = new HashSet<Topology>();
        for (var info : node.info().members()) {
            var member = info.member();
            boolean votes = voters.contains(member.uuid());
            boolean present = info.state() == MemberInfo.State.ALIVE || info.state() == MemberInfo.State.SUSPECT;
            if (!present || member.lite() && !votes) continue;
            var machine = info.topology();
            if (machine.host().isEmpty()) {
                gaps.add(member.uuid() + ": its machine is not declared, set LEGIO_HOST");
                continue;
            }
            if (!member.lite()) storage.add(machine);
            String other = votes ? owners.putIfAbsent(machine, member.uuid()) : null;
            if (other != null) gaps.add(other + " and " + member.uuid() + ": these voters declare the same machine");
        }
        if (storage.size() < 2) gaps.add("two data members on distinct machines are needed");
    }

    private boolean computes(Member member) {
        return host.directory().targets(Compute.WORKER).stream()
                .anyMatch(target -> target.uuid().equals(member.uuid()));
    }
}
