package io.fginc.legio.internal.data;

import io.fginc.legio.LegioConfig;
import io.fginc.legio.Member;
import io.fginc.legio.api.LegioException;
import io.fginc.legio.internal.cluster.Membership;
import io.fginc.legio.internal.data.QueryMessages.QueryPart;
import io.fginc.legio.internal.data.QueryMessages.QueryRequest;
import io.fginc.legio.internal.data.QueryMessages.QueryResponse;
import io.fginc.legio.internal.net.Messenger;
import io.fginc.legio.internal.partition.PartitionService;
import io.fginc.legio.internal.partition.PartitionTable;
import io.fginc.legio.internal.time.Scheduler;
import io.fginc.legio.spi.Clock;
import io.fginc.legio.spi.Message;
import io.fginc.legio.spi.QueryStore;
import java.io.IOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;

/**
 * Distributed queries of the maps, both ends.
 *
 * <p><b>Caller.</b> Groups the partitions by their primary in its table and sends each member one
 * {@link QueryRequest}; keeps the items of each partition from the first answer that has them, and
 * sends the partitions that came back in {@code retry}, or whose member did not answer, to their
 * primary of the moment, until every partition answered once or {@code operationTimeout}.
 *
 * <p><b>Member.</b> Reads each requested partition it serves as active primary (waiting for one
 * that is syncing) under the partition lock: the live entries the index finds, or all of them;
 * then runs the query on them outside the lock. A partition it does not serve goes back in
 * {@code retry}; so do the partitions left when the answer reaches {@link #ANSWER_BYTES} or half a
 * call timeout, so that an answer stays bounded.
 *
 * <p><b>Indexes.</b> Every second ({@link #maintain}), builds the missing indexes of the
 * partitions this member serves and drops those of the partitions it no longer is primary for.
 */
final class MapQueries {

    /** Items a member puts in one answer before sending the remaining partitions back to ask again. */
    static final long ANSWER_BYTES = 8L << 20;

    /** What a request without a query asks: every entry, its key then its value. */
    private static List<byte[]> everyEntry(List<Maps.KeyValue> entries) {
        List<byte[]> items = new ArrayList<>(2 * entries.size());
        for (Maps.KeyValue e : entries) {
            items.add(e.key());
            items.add(e.value());
        }
        return items;
    }

    private final LegioConfig config;
    private final Clock clock;
    private final Scheduler scheduler;
    private final Membership membership;
    private final PartitionService partitions;
    private final QueryStore<?> indexes;
    private final Messenger messenger;
    private final MapService maps;
    private volatile Maps.QueryCodec codec;
    private volatile boolean running = true;

    MapQueries(
            LegioConfig config,
            Clock clock,
            Scheduler scheduler,
            Membership membership,
            PartitionService partitions,
            QueryStore<?> indexes,
            Messenger messenger,
            MapService maps) {
        this.config = config;
        this.clock = clock;
        this.scheduler = scheduler;
        this.membership = membership;
        this.partitions = partitions;
        this.indexes = indexes;
        this.messenger = messenger;
        this.maps = maps;
    }

    void registerHandlers() {
        messenger.register(QueryResponse.TYPE);
        messenger.register(QueryRequest.TYPE, this::handle);
    }

    void install(Maps.QueryCodec codec) {
        if (this.codec != null) {
            throw new IllegalStateException("Query codec already set");
        }
        this.codec = codec;
    }

    void stop() {
        running = false;
    }

    // --- caller ---------------------------------------------------------------------------------

    Maps.QueryResult query(String map, byte[] query) {
        return ask(map, query);
    }

    /**
     * The live entries of {@code map}, asked partition by partition like a query, so that each
     * answer stays bounded however large the map.
     */
    List<Maps.KeyValue> entries(String map) {
        List<byte[]> items = ask(map, null).items();
        List<Maps.KeyValue> entries = new ArrayList<>(items.size() / 2);
        for (int i = 0; i < items.size(); i += 2) {
            entries.add(new Maps.KeyValue(items.get(i), items.get(i + 1)));
        }
        return entries;
    }

    /** Asks the primaries of every partition; {@code query} {@code null}: every entry, key then value. */
    private Maps.QueryResult ask(String map, byte[] query) {
        long deadline = clock.nanos() + config.operationTimeout().toNanos();
        int count = partitions.partitionCount();
        List<List<byte[]>> answered = new ArrayList<>(count);
        for (int p = 0; p < count; p++) {
            answered.add(null);
        }
        List<Integer> pending = new ArrayList<>(count);
        for (int p = 0; p < count; p++) {
            pending.add(p);
        }
        Exception lastError = null;
        while (!pending.isEmpty()) {
            if (!running) {
                throw new LegioException("Legio node is stopped");
            }
            maps.quorums().check(map, true);
            PartitionTable table = membership.joined() ? partitions.table() : null;
            Map<Member, List<Integer>> byPrimary = new LinkedHashMap<>();
            List<Integer> next = new ArrayList<>();
            for (int p : pending) {
                Member primary = table == null ? null : table.primary(p);
                if (primary == null) {
                    next.add(p);
                } else {
                    byPrimary.computeIfAbsent(primary, m -> new ArrayList<>()).add(p);
                }
            }
            Map<Member, CompletableFuture<Message>> calls = new LinkedHashMap<>();
            List<QueryResponse> answers = new ArrayList<>();
            for (Map.Entry<Member, List<Integer>> e : byPrimary.entrySet()) {
                QueryRequest request = new QueryRequest(map, query, ints(e.getValue()));
                if (isSelf(e.getKey())) {
                    answers.add(handle(request));
                } else {
                    calls.put(e.getKey(), messenger.request(e.getKey().address(), request));
                }
            }
            for (Map.Entry<Member, CompletableFuture<Message>> call : calls.entrySet()) {
                try {
                    if (scheduler.await(call.getValue()) instanceof QueryResponse response) {
                        answers.add(response);
                        continue;
                    }
                    lastError = new IOException(call.getKey() + " could not run the query");
                } catch (ExecutionException e) {
                    lastError = e;
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new LegioException("Interrupted", e);
                }
                next.addAll(byPrimary.get(call.getKey()));
            }
            boolean progress = false;
            for (QueryResponse answer : answers) {
                if (answer.error() != null) {
                    return new Maps.QueryResult(List.of(), answer.error());
                }
                for (QueryPart part : answer.parts()) {
                    if (answered.get(part.partition()) == null) {
                        answered.set(part.partition(), part.items());
                        progress = true;
                    }
                }
                for (int p : answer.retry()) {
                    next.add(p);
                }
            }
            pending = next;
            if (pending.isEmpty()) {
                break;
            }
            if (clock.nanos() > deadline) {
                if (membership.joined() && membership.view().dataMembers().isEmpty()) {
                    throw new LegioException(MapService.NO_DATA_MEMBER);
                }
                throw new LegioException(
                        pending.size() + " partitions of " + map + " found no primary to query within "
                                + config.operationTimeout(),
                        lastError);
            }
            if (!progress) {
                sleep();
            }
        }
        List<byte[]> items = new ArrayList<>();
        for (List<byte[]> part : answered) {
            items.addAll(part);
        }
        return new Maps.QueryResult(items, null);
    }

    // --- member ---------------------------------------------------------------------------------

    /** Runs the query on the requested partitions this member serves; see the class comment. */
    QueryResponse handle(QueryRequest request) {
        Maps.QueryCodec queries = codec;
        boolean all = request.query() == null;
        if (!all && (queries == null || indexes == null)) {
            return new QueryResponse(List.of(), new int[0], new byte[0]);
        }
        if (maps.quorums().refusal(request.map(), true) != null) {
            // nothing read: the caller asks again, and gives up once its own view lacks the members too
            return new QueryResponse(List.of(), request.partitions(), null);
        }
        QueryStore.Plan query;
        try {
            query = all ? null : indexes.plan(request.map(), queries.decode(request.query()));
        } catch (Exception | LinkageError e) {
            return new QueryResponse(List.of(), new int[0], queries.encodeError(e));
        }
        String map = request.map();
        long budget = clock.nanos() + config.callTimeout().toNanos() / 2;
        long bytes = 0;
        List<QueryPart> parts = new ArrayList<>();
        List<Integer> retry = new ArrayList<>();
        int[] requested = request.partitions();
        for (int i = 0; i < requested.length; i++) {
            int p = requested[i];
            if (!parts.isEmpty() && (bytes >= ANSWER_BYTES || clock.nanos() > budget)) {
                for (int j = i; j < requested.length; j++) {
                    retry.add(requested[j]);
                }
                break;
            }
            if (!membership.joined() || !partitions.isPrimary(p)) {
                retry.add(p);
                continue;
            }
            partitions.awaitReady(p);
            List<Maps.KeyValue> entries = maps.readPrimary(map, p, all ? null : () -> query.candidates(p));
            if (entries == null) {
                retry.add(p);
                continue;
            }
            List<byte[]> items;
            try {
                items = all ? everyEntry(entries) : query.run(entries);
            } catch (Exception | LinkageError e) {
                return new QueryResponse(List.of(), new int[0], queries.encodeError(e));
            }
            for (byte[] item : items) {
                bytes += item == null ? 4 : item.length + 4;
            }
            parts.add(new QueryPart(p, items));
        }
        return new QueryResponse(parts, ints(retry), null);
    }

    // --- indexes --------------------------------------------------------------------------------

    /** The provider schedules index work. Only the member may check the role under lock. */
    void maintain() {
        if (indexes == null) return;
        indexes.maintain(new QueryStore.Partitions() {
            @Override
            public int count() {
                return partitions.partitionCount();
            }

            @Override
            public boolean primary(int partition) {
                return partitions.isPrimary(partition);
            }

            @Override
            public int locked(int partition, boolean primary, java.util.function.IntSupplier work) {
                return partitions.withLock(partition, () -> {
                    boolean ready = primary ? partitions.serves(partition) : !partitions.isPrimary(partition);
                    return ready ? work.getAsInt() : 0;
                });
            }
        });
    }

    private boolean isSelf(Member m) {
        return m.uuid().equals(membership.self().uuid());
    }

    private void sleep() {
        try {
            scheduler.sleep(Duration.ofMillis(50));
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new LegioException("Interrupted", e);
        }
    }

    private static int[] ints(List<Integer> values) {
        return values.stream().mapToInt(Integer::intValue).toArray();
    }
}
