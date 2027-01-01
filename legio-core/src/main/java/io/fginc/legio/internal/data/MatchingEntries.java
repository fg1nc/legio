package io.fginc.legio.internal.data;

import io.fginc.legio.LegioConfig;
import io.fginc.legio.Member;
import io.fginc.legio.api.Consistency;
import io.fginc.legio.api.LegioException;
import io.fginc.legio.api.UnknownOutcomeException;
import io.fginc.legio.internal.cluster.Membership;
import io.fginc.legio.internal.data.DataMessages.MapResponse;
import io.fginc.legio.internal.data.DataMessages.PageStart;
import io.fginc.legio.internal.data.DataMessages.Refused;
import io.fginc.legio.internal.data.DataMessages.Unavailable;
import io.fginc.legio.internal.data.MatchMessages.MatchRequest;
import io.fginc.legio.internal.data.MatchMessages.MatchResponse;
import io.fginc.legio.internal.net.MessageTooLarge;
import io.fginc.legio.internal.net.Messenger;
import io.fginc.legio.internal.net.Undelivered;
import io.fginc.legio.internal.partition.PartitionService;
import io.fginc.legio.internal.partition.PartitionTable;
import io.fginc.legio.internal.time.HybridClock;
import io.fginc.legio.spi.Clock;
import io.fginc.legio.spi.Message;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;

/**
 * Operations on the entries of a map that match a predicate, both ends.
 *
 * <p><b>Caller.</b> Sends each member one {@link MatchRequest} for the partitions it is primary for, and
 * goes on with what comes back in {@code retry}, at once, until every partition was visited; gives up
 * after {@code operationTimeout} without progress. A request that never left is sent again. One that
 * left and got no answer is not: the member may have run it, so the outcome is unknown.
 *
 * <p><b>Member.</b> Visits the live entries of a partition in the order of their key bytes: takes at most
 * {@link #KEYS} keys, those the index finds or all of them, reads at most {@link Messenger#PIECE_BYTES}
 * of values under the lock, tests them outside of it, and runs the operation on those that match as a
 * single-key operation, which tests the predicate again under the lock. It stops after a share of
 * {@code callTimeout} or once its results hold {@code PIECE_BYTES}, and answers with the last key
 * handled in each partition left: never with the keys that remain.
 *
 * <p><b>Change of primary.</b> The order of the keys does not depend on the member. The next primary
 * goes on after the last key the previous one accounted for: an entry is handled once.
 */
final class MatchingEntries {

    /** Keys of one partition held at a time. */
    static final int KEYS = 10_000;

    /** Exceptions of the user's code kept, per answer and for the caller. */
    static final int ERRORS = 11;

    private final LegioConfig config;
    private final Clock clock;
    private final HybridClock hybridClock;
    private final Membership membership;
    private final PartitionService partitions;
    private final Messenger messenger;
    private final MapService maps;

    MatchingEntries(
            LegioConfig config,
            Clock clock,
            HybridClock hybridClock,
            Membership membership,
            PartitionService partitions,
            Messenger messenger,
            MapService maps) {
        this.config = config;
        this.clock = clock;
        this.hybridClock = hybridClock;
        this.membership = membership;
        this.partitions = partitions;
        this.messenger = messenger;
        this.maps = maps;
    }

    void registerHandlers() {
        messenger.register(MatchResponse.TYPE);
        messenger.register(MatchRequest.TYPE, this::handle);
    }

    // --- caller ---------------------------------------------------------------------------------

    /** What the answers received so far add up to. */
    private static final class Total {
        long ran;
        long failed;
        /** Whether something was, or may have been, changed. */
        boolean applied;

        final List<Maps.KeyResult> results = new ArrayList<>();
        final List<byte[]> errors = new ArrayList<>();

        void add(MatchResponse answer) {
            ran += answer.ran();
            failed += answer.failed();
            applied |= answer.applied() || answer.ran() > 0;
            for (Maps.KeyValue r : answer.results()) results.add(new Maps.KeyResult(r.key(), r.value(), true));
            for (byte[] error : answer.errors()) if (errors.size() < ERRORS) errors.add(error);
        }
    }

    Maps.Matched run(Consistency level, String map, byte[] selection, MapOperation operation) {
        Total total = new Total();
        try {
            visit(level, map, selection, operation, total);
        } catch (UnknownOutcomeException e) {
            throw e;
        } catch (LegioException e) {
            // a part ran: a plain refusal would say that nothing did
            if (total.applied) throw unknown(map, operation, total, e);
            throw e;
        }
        return new Maps.Matched(total.ran, total.results, total.failed, total.errors);
    }

    private static UnknownOutcomeException unknown(String map, MapOperation operation, Total total, Exception cause) {
        return new UnknownOutcomeException(
                map,
                "matching " + operation.label(),
                new LegioException("stopped with " + total.ran + " entries confirmed: " + cause.getMessage(), cause));
    }

    private void visit(Consistency level, String map, byte[] selection, MapOperation operation, Total total) {
        maps.requireClientWrite(map);
        long deadline = clock.nanos() + config.operationTimeout().toNanos();
        List<PageStart> pending = new ArrayList<>(partitions.partitionCount());
        for (int p = 0; p < partitions.partitionCount(); p++) pending.add(new PageStart(p, null));
        Throwable lastError = null;
        while (true) {
            maps.checkServing(map, operation);
            Map<Member, List<PageStart>> byPrimary = new LinkedHashMap<>();
            List<PageStart> next = new ArrayList<>();
            PartitionTable table = membership.joined() ? partitions.table() : null;
            for (PageStart start : pending) {
                Member primary = table == null ? null : table.primary(start.partition());
                if (primary == null) {
                    next.add(start);
                } else {
                    byPrimary.computeIfAbsent(primary, m -> new ArrayList<>()).add(start);
                }
            }
            // Dated when it leaves: no earlier request of this call can still be on its way.
            long issuedAt = hybridClock.now();
            Map<Member, CompletableFuture<Message>> calls = new LinkedHashMap<>();
            MatchRequest here = null;
            for (Map.Entry<Member, List<PageStart>> e : byPrimary.entrySet()) {
                MatchRequest request = new MatchRequest(level, issuedAt, map, selection, operation, e.getValue());
                if (e.getKey().uuid().equals(membership.self().uuid())) {
                    here = request;
                } else {
                    calls.put(e.getKey(), messenger.request(e.getKey().address(), request));
                }
            }
            List<MatchResponse> answers = new ArrayList<>();
            if (here != null) answers.add(handle(here));
            IOException lost = null;
            LegioException refused = null;
            // Every answer is read before any failure is thrown: it says what was done.
            for (Map.Entry<Member, CompletableFuture<Message>> call : calls.entrySet()) {
                try {
                    Message answer = messenger.await(call.getKey().address(), call.getValue());
                    if (answer instanceof MatchResponse response) {
                        answers.add(response);
                    } else {
                        lost = new IOException(call.getKey() + " could not run the request: " + answer);
                    }
                } catch (Undelivered e) {
                    lastError = e;
                    next.addAll(byPrimary.get(call.getKey()));
                } catch (MessageTooLarge e) {
                    refused = new LegioException("Write to " + map + " refused: " + e.getMessage(), e);
                } catch (IOException e) {
                    lost = e;
                }
            }
            boolean progress = false;
            for (MatchResponse answer : answers) {
                total.add(answer);
                progress |= answer.progress();
                next.addAll(answer.retry());
                if (answer.refusal() != null) {
                    refused = new LegioException("Write to " + map + " refused: " + answer.refusal());
                }
            }
            if (lost != null) throw unknown(map, operation, total, lost);
            if (refused != null) throw refused;
            if (next.isEmpty()) return;
            pending = next;
            if (progress) {
                deadline = clock.nanos() + config.operationTimeout().toNanos();
                continue;
            }
            if (clock.nanos() > deadline) throw maps.unserved(map, pending.size() + " partitions", lastError);
            maps.pause();
        }
    }

    // --- member ---------------------------------------------------------------------------------

    /** What this member did for one request; becomes its {@link MatchResponse}. */
    private final class Run {
        final MatchRequest request;
        final MapService.Prepared prepared;
        final long stopAt = clock.nanos() + config.callTimeout().toNanos() / MapService.BATCH_SHARE;
        final List<CompletableFuture<Void>> backups = new ArrayList<>();
        final List<Maps.KeyValue> results = new ArrayList<>();
        final List<byte[]> errors = new ArrayList<>();
        final List<PageStart> retry = new ArrayList<>();
        boolean progress;
        long ran;
        long failed;
        long answered;
        String refusal;
        boolean applied;

        Run(MatchRequest request, MapService.Prepared prepared) {
            this.request = request;
            this.prepared = prepared;
        }

        /** Whether to answer now. Never before something was handled, so that each request goes on. */
        boolean over() {
            return progress && (clock.nanos() > stopAt || answered >= Messenger.PIECE_BYTES);
        }

        MatchResponse response() {
            return new MatchResponse(progress, ran, results, failed, errors, retry, refusal, applied);
        }
    }

    MatchResponse handle(MatchRequest request) {
        if (maps.quorums().refusal(request.map(), false) != null) {
            // nothing applied: the caller asks again, and gives up once its own view lacks the members too
            return new MatchResponse(false, 0, List.of(), 0, List.of(), request.starts(), null, false);
        }
        MapService.Prepared prepared = maps.prepare(request.operation(), request.map(), request.selection());
        if (prepared.refusal() != null) {
            return new MatchResponse(false, 0, List.of(), 0, List.of(), List.of(), prepared.refusal(), false);
        }
        Run run = new Run(request, prepared);
        try {
            List<PageStart> starts = request.starts();
            for (int i = 0; i < starts.size() && run.refusal == null; i++) {
                if (run.over()) {
                    run.retry.addAll(starts.subList(i, starts.size()));
                    break;
                }
                PageStart rest = visit(run, starts.get(i));
                if (rest == null) {
                    run.progress = true;
                } else {
                    run.retry.add(rest);
                }
            }
        } catch (LegioException | UncheckedIOException e) {
            run.refusal = String.valueOf(e.getMessage()); // turned read-only on the way, for example
        } catch (RuntimeException e) {
            run.refusal = "failed on " + membership.self() + ": " + e;
            run.applied = true; // not known: somewhere in the middle of an entry
        }
        maps.awaitBackups(run.backups);
        return run.response();
    }

    /** Visits one partition; where to go on, {@code null} at its end. */
    private PageStart visit(Run run, PageStart start) {
        int p = start.partition();
        String map = run.request.map();
        if (!membership.joined() || !partitions.isPrimary(p)) return start;
        partitions.awaitReady(p);
        byte[] cursor = start.after();
        while (true) {
            List<byte[]> keys = maps.keysAfter(map, p, cursor, run.prepared.plan(), KEYS);
            if (keys == null) return new PageStart(p, cursor);
            for (int read = 0; read < keys.size(); ) {
                MapService.Piece piece = maps.readPiece(map, p, keys, read, Messenger.PIECE_BYTES);
                if (piece == null || run.over()) return new PageStart(p, cursor);
                for (Maps.KeyValue entry : piece.entries()) {
                    if (run.over() || !handle(run, entry)) return new PageStart(p, cursor);
                    if (run.refusal != null) return null;
                    cursor = entry.key();
                    run.progress = true;
                }
                read = piece.next();
                run.progress = true;
                cursor = keys.get(read - 1);
            }
            if (keys.size() < KEYS) {
                maps.keysRead(map, p);
                return null;
            }
        }
    }

    /** Handles one entry; false when this member no longer serves it: nothing was done, its next primary does. */
    private boolean handle(Run run, Maps.KeyValue entry) {
        byte[] key = entry.key();
        try {
            if (!run.prepared.selection().test(key, entry.value())) return true;
        } catch (Exception | LinkageError e) {
            // tested again below, on the entry as it is then: only that test counts
        }
        Message answer = maps.executeMatching(
                run.request.level(),
                run.request.issuedAt(),
                run.request.map(),
                key,
                run.request.operation(),
                run.prepared,
                run.backups);
        switch (answer) {
            case MapResponse r
            when !r.primary() -> {
                return false;
            }
            case MapResponse r when maps.skipped(r) -> {}
            case MapResponse r
            when r.flag() -> {
                run.ran++;
                if (r.value() != null) {
                    run.results.add(new Maps.KeyValue(key, r.value()));
                    run.answered += key.length + r.value().length + 2 * Integer.BYTES;
                }
            }
            case MapResponse r -> {
                run.failed++;
                if (run.errors.size() < ERRORS && r.value() != null) {
                    run.errors.add(r.value());
                    run.answered += r.value().length;
                }
            }
            case Unavailable u -> {
                run.applied |= u.applied();
                run.refusal = new Maps.NotEnoughCopiesException(run.request.level(), partitions.partitionOf(key), u)
                        .getMessage();
            }
            case Refused r -> {
                if (maps.quorumLost(r)) return false;
                run.refusal = r.reason();
            }
            default -> run.refusal = "a newer version superseded this write";
        }
        return true;
    }
}
