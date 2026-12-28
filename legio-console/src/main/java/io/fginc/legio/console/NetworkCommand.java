package io.fginc.legio.console;

import io.fginc.legio.ClusterInfo;
import io.fginc.legio.Member;
import io.fginc.legio.MemberInfo;
import io.fginc.legio.MigrationInfo;
import io.fginc.legio.api.LegioException;
import java.time.Instant;
import java.util.ArrayDeque;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeoutException;
import java.util.function.Function;
import java.util.function.Supplier;
import picocli.CommandLine.Command;
import picocli.CommandLine.Parameters;

/** A single round of direct probes from the local member, in member list order. */
@Command(
        name = "network",
        description = "check direct reachability from this member and show local copies still syncing")
final class NetworkCommand implements ConsoleCommand {
    private static final int WINDOW = 16;

    private final Supplier<ClusterInfo> localView;
    private final Function<Member, CompletableFuture<Void>> probe;
    private final ConsoleOutput out;

    @Parameters(arity = "0..1", paramLabel = "<uuid>", description = "full id of an alive or suspected remote member")
    String uuid;

    NetworkCommand(
            Supplier<ClusterInfo> localView, Function<Member, CompletableFuture<Void>> probe, ConsoleOutput out) {
        this.localView = localView;
        this.probe = probe;
        this.out = out;
    }

    private record Attempt(MemberInfo peer, Instant started, CompletableFuture<Void> response) {}

    @Override
    public void run() throws InterruptedException {
        var info = localView.get();
        var peers = info.members().stream()
                .filter(peer -> !peer.local()
                        && (peer.state() == MemberInfo.State.ALIVE || peer.state() == MemberInfo.State.SUSPECT))
                .filter(peer -> uuid == null || peer.member().uuid().equals(uuid))
                .toList();
        if (uuid != null && peers.isEmpty()) {
            throw new IllegalArgumentException("expected the full uuid of an alive or suspected remote member");
        }
        String source = label(info.localMember());
        var syncing = info.migrations();
        var ids = syncing.stream().limit(16).map(MigrationInfo::partition).toList();
        out.println(source + " local SYNCING copies: " + syncing.size()
                + (ids.isEmpty() ? "" : " partitions " + ids)
                + (syncing.size() > ids.size() ? " ..." : ""));
        if (peers.isEmpty()) {
            out.println("No remote members to probe");
            return;
        }

        int failed = 0;
        var pending = new ArrayDeque<Attempt>();
        for (MemberInfo peer : peers) {
            pending.addLast(new Attempt(peer, Instant.now(), probe.apply(peer.member())));
            if (pending.size() == WINDOW) failed += report(source, pending.removeFirst());
        }
        while (!pending.isEmpty()) failed += report(source, pending.removeFirst());
        if (failed > 0) throw new LegioException(failed + " of " + peers.size() + " direct probes failed");
    }

    private int report(String source, Attempt attempt) throws InterruptedException {
        var peer = attempt.peer();
        String path = attempt.started() + " " + source + " -> " + label(peer.member()) + " " + peer.state();
        try {
            attempt.response().get();
            out.println(path + " REACHABLE");
            return 0;
        } catch (ExecutionException failed) {
            // Transport and peer messages may contain sensitive or untrusted text.
            Throwable cause = failed.getCause();
            String reason = switch (cause) {
                case TimeoutException e -> "TIMEOUT";
                case IllegalArgumentException e -> "MEMBER_CHANGED";
                case LegioException e -> "NO_ACK";
                default -> "FAILED (" + cause.getClass().getSimpleName() + ")";
            };
            out.println(path + " " + reason);
            return 1;
        }
    }

    private static String label(Member member) {
        String host = member.host();
        if (host.contains(":") && !host.startsWith("[")) host = "[" + host + "]";
        return member.uuid() + "@" + host + ":" + member.port();
    }
}
