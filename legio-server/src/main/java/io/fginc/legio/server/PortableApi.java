package io.fginc.legio.server;

import static io.fginc.legio.api.protocol.ServiceWire.fields;
import static io.fginc.legio.operations.ComputeWire.encode;
import static io.fginc.legio.operations.ComputeWire.lines;

import com.sun.net.httpserver.HttpExchange;
import io.fginc.legio.LegioNode;
import io.fginc.legio.api.Compute.*;
import io.fginc.legio.api.Coordination;
import io.fginc.legio.api.LegioException;
import io.fginc.legio.api.LegioMap;
import io.fginc.legio.api.Schedule;
import io.fginc.legio.api.UnknownOutcomeException;
import io.fginc.legio.api.protocol.ObjectsWire;
import io.fginc.legio.api.protocol.ServiceWire;
import io.fginc.legio.operations.BatchOperations;
import io.fginc.legio.operations.BatchOperations.Action;
import io.fginc.legio.operations.ComputeWire;
import io.fginc.legio.operations.DetachedBatches;
import io.fginc.legio.operations.DetachedBatches.BatchAction;
import io.fginc.legio.operations.DurableTasks;
import io.fginc.legio.operations.StreamingOperations;
import io.fginc.legio.reports.Json;
import java.io.IOException;
import java.time.Duration;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;

/** Bounded, explicitly dispatched plans. A CP ticket is a capability, never part of a URL or log. */
final class PortableApi implements AutoCloseable {
    static final String PATH = "/portable/";
    private static final int MAX_BYTES = 4 * 1024 * 1024;
    private static final String HEADER = "X-Legio-Session";
    private final LegioNode node;
    private final HttpKeyLimit keys;
    private final ConcurrentHashMap<String, Lease> sessions = new ConcurrentHashMap<>();
    private boolean closed;

    PortableApi(LegioNode node, HttpKeyLimit keys) {
        this.node = node;
        this.keys = keys;
    }

    private static void operator(HttpExchange ex, boolean authenticated) {
        if (!MapAccess.operator(ex) || (authenticated && ex.getPrincipal() == null)) throw new SecurityException();
    }

    void handle(HttpExchange ex) throws IOException {
        ex.getResponseHeaders().set("Cache-Control", "no-store");
        if (!"POST".equals(ex.getRequestMethod())) {
            Http.sendError(ex, 405, "Expected POST");
            return;
        }
        try {
            String path = ex.getRequestURI().getRawPath().substring(PATH.length());
            boolean cp = path.startsWith("cp/");
            boolean permits = path.startsWith("cp-semaphore/");
            boolean reference = path.startsWith("reference/");
            boolean cpMap = path.startsWith("cp-map/");
            boolean latch = path.startsWith("latch/");
            if (cp || permits || cpMap || reference || latch) operator(ex, true);
            byte[] bytes = ex.getRequestBody().readNBytes(MAX_BYTES + 1);
            if (bytes.length > MAX_BYTES) {
                Http.sendError(ex, 413, "Plan too large");
                return;
            }
            String body = new String(bytes, java.nio.charset.StandardCharsets.US_ASCII);
            String result;
            if (cp) result = cp(ex, path.substring(3), body);
            else if (permits) result = inSession(ex, session -> permits(ex, session, path.substring(13), body));
            else if (cpMap) result = inSession(ex, session -> mapWrite(ex, session, path.substring(7), body));
            else if (reference) result = reference(ex, path.substring(10), body);
            else if (latch) result = latch(ex, path.substring(6), body);
            else if (path.startsWith("object/")) result = object(ex, path.substring(7), body);
            else if (path.startsWith("task/")) result = task(ex, path.substring(5), body);
            else if (path.startsWith("compute/")) result = compute(ex, path.substring(8), body);
            else if (path.equals("schedule/add") || path.equals("schedule/runs"))
                result = schedule(ex, path.substring(9), body);
            else {
                Http.sendError(ex, 404, "Unknown operation");
                return;
            }
            if (result != null) Http.send(ex, 200, result);
        } catch (SecurityException denied) {
            Http.sendError(ex, 403, "Forbidden");
        } catch (Coordination.Lost expired) {
            Http.sendError(ex, 410, "Session expired");
        } catch (IllegalArgumentException | NullPointerException invalid) {
            Http.sendError(ex, 400, "Invalid plan or arguments");
        } catch (InterruptedException stopped) {
            Thread.currentThread().interrupt();
            Http.sendError(ex, 503, "Interrupted");
        } catch (io.fginc.legio.JobRefusedException refused) {
            Http.sendError(ex, 503, refused.getMessage());
        } catch (UnknownOutcomeException uncertain) {
            Http.sendError(ex, 503, "Unknown outcome");
        } catch (java.util.concurrent.CancellationException cancelled) {
            jobError(ex, "CANCELLED", "Job cancelled");
        } catch (IllegalMonitorStateException | IllegalStateException | ClassCastException refused) {
            Http.sendError(ex, 409, "Operation refused");
        } catch (RuntimeException failure) {
            Http.sendError(ex, 503, "Cluster operation failed");
        }
    }

    /** One operation of an atomic reference. No session: the reference belongs to nobody. */
    private String reference(HttpExchange ex, String operation, String body) throws IOException {
        try {
            return switch (operation) {
                case "get" -> {
                    var f = ComputeWire.read(body, 1);
                    yield fields(node.atomicReference(f.get(0)).get());
                }
                case "set" -> {
                    var f = ComputeWire.read(body, 2);
                    node.atomicReference(f.get(0)).set(f.get(1));
                    yield "";
                }
                case "get-and-set" -> {
                    var f = ComputeWire.read(body, 2);
                    yield fields(node.atomicReference(f.get(0)).getAndSet(f.get(1)));
                }
                case "compare-and-set" -> {
                    var f = ComputeWire.read(body, 3);
                    yield fields(node.atomicReference(f.get(0)).compareAndSet(f.get(1), f.get(2)));
                }
                default -> {
                    Http.sendError(ex, 404, "Unknown operation");
                    yield null;
                }
            };
        } catch (UnknownOutcomeException uncertain) {
            throw uncertain;
        } catch (LegioException certain) {
            Http.sendError(ex, 503, ServiceWire.NOTHING_CHANGED);
            return null;
        }
    }

    /** One operation of a count down latch. No session: the count belongs to nobody. */
    private String latch(HttpExchange ex, String operation, String body) throws IOException, InterruptedException {
        try {
            return switch (operation) {
                case "try-set-count" -> {
                    var f = ComputeWire.read(body, 2);
                    yield fields(node.countDownLatch(f.get(0)).trySetCount(Integer.parseInt(f.get(1))));
                }
                case "count-down" -> {
                    var f = ComputeWire.read(body, 1);
                    node.countDownLatch(f.get(0)).countDown();
                    yield "";
                }
                case "get-count" -> {
                    var f = ComputeWire.read(body, 1);
                    yield fields(node.countDownLatch(f.get(0)).getCount());
                }
                case "await" -> {
                    var f = ComputeWire.read(body, 2);
                    var timeout = Duration.ofMillis(Long.parseLong(f.get(1)));
                    yield fields(node.countDownLatch(f.get(0)).await(timeout));
                }
                default -> {
                    Http.sendError(ex, 404, "Unknown operation");
                    yield null;
                }
            };
        } catch (UnknownOutcomeException uncertain) {
            throw uncertain;
        } catch (LegioException certain) {
            Http.sendError(ex, 503, ServiceWire.NOTHING_CHANGED);
            return null;
        }
    }

    /**
     * One operation on the objects of the cluster, for the operator. A destruction also needs the token to be
     * configured.
     */
    private String object(HttpExchange ex, String operation, String body) throws IOException {
        operator(ex, operation.equals("destroy"));
        var objects = node.objects();
        try {
            return switch (operation) {
                case "list" -> {
                    String type = ComputeWire.read(body, 1).getFirst();
                    yield ObjectsWire.encode(type == null ? objects.list() : objects.list(type));
                }
                case "statistics" -> {
                    var f = ComputeWire.read(body, 2);
                    yield ObjectsWire.encode(
                            objects.statistics(Objects.requireNonNull(f.get(0)), Objects.requireNonNull(f.get(1))));
                }
                case "destroy" -> {
                    var f = ComputeWire.read(body, 2);
                    boolean existed =
                            objects.destroy(Objects.requireNonNull(f.get(0)), Objects.requireNonNull(f.get(1)));
                    yield fields(existed);
                }
                default -> {
                    Http.sendError(ex, 404, "Unknown operation");
                    yield null;
                }
            };
        } catch (UnknownOutcomeException uncertain) {
            throw uncertain;
        } catch (LegioException certain) {
            Http.sendError(ex, 503, ServiceWire.NOTHING_CHANGED);
            return null;
        }
    }

    private static final class Lease {
        final Coordination session;
        final long duration;
        volatile long expires;

        Lease(Coordination session, long millis) {
            this.session = session;
            duration = TimeUnit.MILLISECONDS.toNanos(millis);
            touch();
        }

        void touch() {
            expires = System.nanoTime() + duration;
        }

        boolean expired() {
            return System.nanoTime() - expires >= 0;
        }
    }

    private synchronized String open(Duration duration) {
        if (closed) throw new Coordination.Lost();
        // The member's own scheduler releases all holds, even if a disconnected client never returns.
        sessions.entrySet().removeIf(entry -> entry.getValue().expired());
        if (sessions.size() >= 256) throw new IllegalStateException("Too many sessions");
        String ticket = UUID.randomUUID().toString();
        sessions.put(ticket, new Lease(node.openSession(duration), duration.toMillis()));
        return fields(ticket);
    }

    private String cp(HttpExchange ex, String op, String body) throws IOException, InterruptedException {
        if (op.equals("open"))
            return open(
                    Duration.ofMillis(Long.parseLong(ComputeWire.read(body, 1).getFirst())));
        if (op.equals("close")) {
            String ticket = ticket(ex);
            var lease = lease(ticket);
            ComputeWire.read(body, 0);
            sessions.remove(ticket, lease);
            lease.session.close();
            return "";
        }
        return inSession(ex, session -> coordinate(ex, session, op, body));
    }

    private static String ticket(HttpExchange ex) {
        var tokens = ex.getRequestHeaders().get(HEADER);
        if (tokens == null || tokens.size() != 1) throw new Coordination.Lost();
        return tokens.getFirst();
    }

    private Lease lease(String ticket) {
        var lease = sessions.get(ticket);
        if (lease == null) throw new Coordination.Lost();
        return lease;
    }

    private interface SessionCall {
        String on(Coordination session) throws IOException, InterruptedException;
    }

    /** Runs one operation of the session the request names, and renews its lease. */
    private String inSession(HttpExchange ex, SessionCall call) throws IOException, InterruptedException {
        String ticket = ticket(ex);
        var lease = lease(ticket);
        try {
            if (lease.expired()) {
                lease.session.close();
                throw new Coordination.Lost();
            }
            String result = call.on(lease.session);
            lease.touch();
            return result;
        } catch (Coordination.Lost expired) {
            sessions.remove(ticket, lease);
            throw expired;
        }
    }

    @Override
    public synchronized void close() {
        closed = true;
        for (var lease : sessions.values()) {
            try {
                lease.session.close();
            } catch (IOException ignored) {
                /* member lease also expires */
            }
        }
        sessions.clear();
    }

    private static void jobError(HttpExchange ex, String state, String error) throws IOException {
        Http.sendJson(
                ex,
                409,
                new Json()
                        .object()
                        .field("error", error)
                        .field("jobState", state)
                        .end());
    }

    private String task(HttpExchange ex, String operation, String body) throws IOException, InterruptedException {
        operator(ex, true);
        if (operation.equals("submit")) return compute(ex, "submit-detached", body);
        var tasks = DurableTasks.on(node);
        var id = Objects.requireNonNull(ComputeWire.read(body, 1).getFirst());
        try {
            return switch (operation) {
                case "status" -> {
                    var value = tasks.taskStatus(id);
                    yield fields(value == null ? null : encode(value));
                }
                case "read" -> encode(tasks.readResult(id));
                case "take" -> encode(tasks.takeResult(id));
                case "cancel" -> fields(tasks.cancelTask(id));
                case "release" -> fields(tasks.releaseResult(id));
                default -> {
                    Http.sendError(ex, 404, "Unknown operation");
                    yield null;
                }
            };
        } catch (io.fginc.legio.JobResultExpiredException expired) {
            Http.sendError(ex, 410, "Job result expired");
        } catch (io.fginc.legio.JobFailedException failed) {
            jobError(ex, "FAILED", "Job failed");
        } catch (UnknownOutcomeException lost) {
            Http.sendError(ex, 504, "Unknown task outcome. Check task status.");
        }
        return null;
    }

    private String compute(HttpExchange ex, String operation, String body) throws IOException, InterruptedException {
        var target = node.compute();
        return switch (operation) {
            case "query" -> {
                var f = ComputeWire.read(body, 3);
                var plan = ComputeWire.query(f.getFirst());
                if (!MapAccess.allow(ex, plan.map(), false)) yield null;
                yield encode(target.query(plan, f.get(1), Integer.parseInt(f.get(2))));
            }
            case "describe" -> {
                operator(ex, false);
                var f = ComputeWire.read(body, 4);
                yield encode(target.describe(
                        Objects.requireNonNull(f.get(0)),
                        Objects.requireNonNull(f.get(1)),
                        f.get(2),
                        Integer.parseInt(f.get(3))));
            }
            case "execute-on-key" -> {
                var f = ComputeWire.read(body, 3);
                if (!MapAccess.allow(ex, f.getFirst(), true)) yield null;
                if (!keys.allows(ex, f.get(1))) yield null;
                yield encode(target.executeOnKey(
                        Objects.requireNonNull(f.get(0)),
                        Objects.requireNonNull(f.get(1)),
                        ComputeWire.processor(f.get(2))));
            }
            case "execute-on-keys" -> {
                var f = ComputeWire.read(body, 3);
                if (!MapAccess.allow(ex, f.getFirst(), true)) yield null;
                var names = ComputeWire.boundedList(f.get(1), LegioMap.MAX_ENTRIES);
                for (var key : names) if (!keys.allows(ex, key)) yield null;
                yield lines(
                        target.executeOnKeys(Objects.requireNonNull(f.get(0)), names, ComputeWire.processor(f.get(2))),
                        ComputeWire::encode);
            }
            case "execute-on-entries" -> {
                operator(ex, true);
                var f = ComputeWire.read(body, 2);
                yield lines(
                        target.executeOnEntries(Objects.requireNonNull(f.get(0)), ComputeWire.processor(f.get(1))),
                        ComputeWire::encode);
            }
            case "applications" -> {
                operator(ex, false);
                ComputeWire.read(body, 0);
                yield lines(target.applications(), ComputeWire::encode);
            }
            case "undeploy" -> {
                if (!MapAccess.administrator(ex)) yield null;
                var f = ComputeWire.read(body, 1);
                boolean removed = target.undeploy(Objects.requireNonNull(f.get(0)));
                if (removed)
                    org.slf4j.LoggerFactory.getLogger(PortableApi.class)
                            .info("Application {} undeployed over HTTP", f.get(0));
                yield fields(removed);
            }
            case "execute" -> {
                operator(ex, true);
                var f = ComputeWire.read(body, 2);
                var destination = ComputeWire.destination(f.get(1));
                if (destination.key() != null && !keys.allows(ex, destination.key())) yield null;
                yield lines(target.execute(ComputeWire.task(f.get(0)), destination), ComputeWire::encode);
            }
            case "submit" -> {
                operator(ex, true);
                var f = ComputeWire.read(body, 2);
                yield fields(target.submit(Objects.requireNonNull(f.get(0)), ComputeWire.task(f.get(1))));
            }
            case "submit-detached" -> {
                operator(ex, true);
                var f = ComputeWire.read(body, 5);
                var task = ComputeWire.task(f.get(1));
                var readers = ComputeWire.boundedList(f.get(2), LegioMap.MAX_ENTRIES);
                var controllers = ComputeWire.boundedList(f.get(3), LegioMap.MAX_ENTRIES);
                try {
                    yield encode(target.submitDetached(
                            Objects.requireNonNull(f.getFirst()),
                            task,
                            readers,
                            controllers,
                            Duration.ofMillis(Long.parseLong(f.get(4)))));
                } catch (io.fginc.legio.JobRefusedException refused) {
                    if (refused.reason() == io.fginc.legio.JobRefusedException.Reason.CONFLICT)
                        Http.sendError(ex, 409, "Job ID already reserved for another definition");
                    else Http.sendError(ex, 503, refused.getMessage());
                    yield null;
                } catch (UnknownOutcomeException lost) {
                    Http.sendError(
                            ex, 504, "Unknown submission outcome. Retry the identical definition with the same ID.");
                    yield null;
                }
            }
            case "schedule" -> {
                operator(ex, true);
                var f = ComputeWire.read(body, 3);
                yield fields(target.schedule(
                        Objects.requireNonNull(f.get(0)),
                        Objects.requireNonNull(f.get(1)),
                        ComputeWire.task(f.get(2))));
            }
            case "service" -> {
                operator(ex, true);
                var f = ComputeWire.read(body, 2);
                yield fields(target.service(Objects.requireNonNull(f.get(0)), ComputeWire.task(f.get(1))));
            }
            case "jobs" -> {
                operator(ex, false);
                ComputeWire.read(body, 0);
                yield lines(target.jobs(), ComputeWire::encode);
            }
            case "durable-progress" -> {
                String id = Objects.requireNonNull(ComputeWire.read(body, 1).getFirst());
                MapAccess.batch(ex, id, false);
                var progress = DetachedBatches.on(node).durableProgress(id);
                yield fields(progress == null ? null : encode(progress));
            }
            case "batch" -> {
                String id = Objects.requireNonNull(ComputeWire.read(body, 1).getFirst());
                MapAccess.batch(ex, id, false);
                yield encode(DetachedBatches.on(node).batch(id));
            }
            case "batch-page" -> {
                var f = ComputeWire.read(body, 4);
                String id = Objects.requireNonNull(f.getFirst());
                MapAccess.batch(ex, id, false);
                var batches = DetachedBatches.on(node);
                long index = Long.parseLong(f.get(2));
                int limit = Integer.parseInt(f.get(3));
                var rows = batches.batchPage(id, f.get(1), index, limit);
                yield lines(rows, ComputeWire::encode);
            }
            case "batch-control" -> {
                var f = ComputeWire.read(body, 3);
                String id = Objects.requireNonNull(f.getFirst());
                MapAccess.batch(ex, id, true);
                var batches = DetachedBatches.on(node);
                yield encode(batches.controlBatch(id, f.get(1), BatchAction.valueOf(f.get(2))));
            }
            case "job" -> {
                operator(ex, false);
                var f = ComputeWire.read(body, 1);
                var value = target.job(Objects.requireNonNull(f.get(0)));
                yield fields(value == null ? null : encode(value));
            }
            case "result" -> {
                operator(ex, true);
                String id = Objects.requireNonNull(ComputeWire.read(body, 1).get(0));
                try {
                    yield encode(target.result(id));
                } catch (io.fginc.legio.JobResultExpiredException expired) {
                    Http.sendError(ex, 410, "Job result expired");
                    yield null;
                } catch (io.fginc.legio.JobFailedException failure) {
                    // Never look up the name again: it may already denote a different execution.
                    String error = failure.getMessage();
                    jobError(ex, "FAILED", error == null ? "Job failed" : "Job failed: " + error);
                    yield null;
                }
            }
            case "cancel" -> {
                operator(ex, true);
                var f = ComputeWire.read(body, 1);
                yield fields(target.cancel(Objects.requireNonNull(f.get(0))));
            }
            case "remove-job" -> {
                operator(ex, true);
                var f = ComputeWire.read(body, 1);
                yield fields(target.removeJob(Objects.requireNonNull(f.getFirst())));
            }
            case "count" -> {
                operator(ex, false);
                var f = ComputeWire.read(body, 2);
                yield encode(
                        BatchOperations.on(node).count(Objects.requireNonNull(f.get(0)), Action.valueOf(f.get(1))));
            }
            case "start-dataset" -> {
                operator(ex, true);
                var f = ComputeWire.read(body, 2);
                yield fields(BatchOperations.on(node)
                        .startDataset(Objects.requireNonNull(f.get(0)), Action.valueOf(f.get(1))));
            }
            case "datasets" -> {
                operator(ex, false);
                ComputeWire.read(body, 0);
                yield lines(BatchOperations.on(node).datasets(), ComputeWire::encode);
            }
            case "dataset" -> {
                operator(ex, false);
                var f = ComputeWire.read(body, 1);
                var value = BatchOperations.on(node).dataset(Objects.requireNonNull(f.get(0)));
                yield fields(value == null ? null : encode(value));
            }
            case "outcome" -> {
                operator(ex, false);
                var f = ComputeWire.read(body, 1);
                var value = BatchOperations.on(node).outcome(Objects.requireNonNull(f.get(0)));
                yield fields(value == null ? null : encode(value));
            }
            case "cancel-dataset" -> {
                operator(ex, true);
                var f = ComputeWire.read(body, 1);
                yield fields(BatchOperations.on(node).cancelDataset(Objects.requireNonNull(f.get(0))));
            }
            case "start-stream" -> {
                operator(ex, true);
                var f = ComputeWire.read(body, 1);
                yield encode(StreamingOperations.on(node).startStream(ComputeWire.pipeline(f.get(0))));
            }
            case "streams" -> {
                operator(ex, false);
                ComputeWire.read(body, 0);
                yield lines(StreamingOperations.on(node).streams(), ComputeWire::encode);
            }
            case "stream" -> {
                operator(ex, false);
                var f = ComputeWire.read(body, 1);
                var value = StreamingOperations.on(node).stream(Objects.requireNonNull(f.get(0)));
                yield fields(value == null ? null : encode(value));
            }
            case "cancel-stream" -> {
                operator(ex, true);
                var f = ComputeWire.read(body, 1);
                StreamingOperations.on(node).cancelStream(Objects.requireNonNull(f.get(0)));
                yield "";
            }
            default -> throw new IllegalArgumentException("Invalid operation");
        };
    }

    /** The operations of a semaphore behind {@code Capabilities.CP_SEMAPHORE_PERMITS}. */
    private static String permits(HttpExchange ex, Coordination target, String operation, String body)
            throws IOException, InterruptedException {
        return switch (operation) {
            case "drain" -> {
                var f = ComputeWire.read(body, 1);
                yield fields(target.drainPermits(Objects.requireNonNull(f.get(0))));
            }
            case "increase" -> {
                var f = ComputeWire.read(body, 2);
                target.increasePermits(Objects.requireNonNull(f.get(0)), Integer.parseInt(f.get(1)));
                yield "";
            }
            case "reduce" -> {
                var f = ComputeWire.read(body, 2);
                target.reducePermits(Objects.requireNonNull(f.get(0)), Integer.parseInt(f.get(1)));
                yield "";
            }
            default -> {
                Http.sendError(ex, 404, "Unknown operation");
                yield null;
            }
        };
    }

    /** The writes of the CP maps behind {@code Capabilities.CP_MAP_WRITES}. */
    private String mapWrite(HttpExchange ex, Coordination target, String operation, String body)
            throws IOException, InterruptedException {
        return switch (operation) {
            case "put-if-absent" -> {
                var f = ComputeWire.read(body, 3);
                if (!keys.allows(ex, f.get(1))) yield null;
                yield fields(target.mapPutIfAbsent(
                        Objects.requireNonNull(f.get(0)),
                        Objects.requireNonNull(f.get(1)),
                        Objects.requireNonNull(f.get(2))));
            }
            case "set" -> {
                var f = ComputeWire.read(body, 3);
                if (!keys.allows(ex, f.get(1))) yield null;
                target.mapSet(
                        Objects.requireNonNull(f.get(0)),
                        Objects.requireNonNull(f.get(1)),
                        Objects.requireNonNull(f.get(2)));
                yield "";
            }
            case "delete" -> {
                var f = ComputeWire.read(body, 2);
                if (!keys.allows(ex, f.get(1))) yield null;
                target.mapDelete(Objects.requireNonNull(f.get(0)), Objects.requireNonNull(f.get(1)));
                yield "";
            }
            default -> {
                Http.sendError(ex, 404, "Unknown operation");
                yield null;
            }
        };
    }

    private String schedule(HttpExchange ex, String operation, String body) throws IOException, InterruptedException {
        operator(ex, true);
        var target = node.compute();
        if (operation.equals("runs")) {
            var f = ComputeWire.read(body, 1);
            return lines(target.runs(Objects.requireNonNull(f.getFirst())), ComputeWire::encode);
        }
        var f = ComputeWire.read(body, 3);
        return fields(target.schedule(
                Objects.requireNonNull(f.get(0)),
                Schedule.parse(Objects.requireNonNull(f.get(1))),
                ComputeWire.task(f.get(2))));
    }

    private String coordinate(HttpExchange ex, Coordination target, String operation, String body)
            throws IOException, InterruptedException {
        return switch (operation) {
            case "renew" -> {
                ComputeWire.read(body, 0);
                target.renew();
                yield "";
            }
            case "try-lock" -> {
                var f = ComputeWire.read(body, 2);
                yield fields(
                        target.tryLock(Objects.requireNonNull(f.get(0)), Duration.ofMillis(Long.parseLong(f.get(1)))));
            }
            case "unlock" -> {
                var f = ComputeWire.read(body, 1);
                target.unlock(Objects.requireNonNull(f.get(0)));
                yield "";
            }
            case "is-locked" -> {
                var f = ComputeWire.read(body, 1);
                yield fields(target.isLocked(Objects.requireNonNull(f.get(0))));
            }
            case "init-semaphore" -> {
                var f = ComputeWire.read(body, 2);
                yield fields(target.initSemaphore(Objects.requireNonNull(f.get(0)), Integer.parseInt(f.get(1))));
            }
            case "try-acquire" -> {
                var f = ComputeWire.read(body, 3);
                yield fields(target.tryAcquire(
                        Objects.requireNonNull(f.get(0)),
                        Integer.parseInt(f.get(1)),
                        Duration.ofMillis(Long.parseLong(f.get(2)))));
            }
            case "release" -> {
                var f = ComputeWire.read(body, 2);
                target.release(Objects.requireNonNull(f.get(0)), Integer.parseInt(f.get(1)));
                yield "";
            }
            case "available-permits" -> {
                var f = ComputeWire.read(body, 1);
                yield fields(target.availablePermits(Objects.requireNonNull(f.get(0))));
            }
            case "get" -> {
                var f = ComputeWire.read(body, 1);
                yield fields(target.get(Objects.requireNonNull(f.get(0))));
            }
            case "set" -> {
                var f = ComputeWire.read(body, 2);
                target.set(Objects.requireNonNull(f.get(0)), Long.parseLong(f.get(1)));
                yield "";
            }
            case "add-and-get" -> {
                var f = ComputeWire.read(body, 2);
                yield fields(target.addAndGet(Objects.requireNonNull(f.get(0)), Long.parseLong(f.get(1))));
            }
            case "get-and-add" -> {
                var f = ComputeWire.read(body, 2);
                yield fields(target.getAndAdd(Objects.requireNonNull(f.get(0)), Long.parseLong(f.get(1))));
            }
            case "compare-and-set" -> {
                var f = ComputeWire.read(body, 3);
                yield fields(target.compareAndSet(
                        Objects.requireNonNull(f.get(0)), Long.parseLong(f.get(1)), Long.parseLong(f.get(2))));
            }
            case "map-get" -> {
                var f = ComputeWire.read(body, 2);
                if (!keys.allows(ex, f.get(1))) yield null;
                yield fields(target.mapGet(Objects.requireNonNull(f.get(0)), Objects.requireNonNull(f.get(1))));
            }
            case "map-put" -> {
                var f = ComputeWire.read(body, 3);
                if (!keys.allows(ex, f.get(1))) yield null;
                yield fields(target.mapPut(
                        Objects.requireNonNull(f.get(0)),
                        Objects.requireNonNull(f.get(1)),
                        Objects.requireNonNull(f.get(2))));
            }
            case "map-remove" -> {
                var f = ComputeWire.read(body, 2);
                if (!keys.allows(ex, f.get(1))) yield null;
                yield fields(target.mapRemove(Objects.requireNonNull(f.get(0)), Objects.requireNonNull(f.get(1))));
            }
            case "map-compare-and-set" -> {
                var f = ComputeWire.read(body, 4);
                if (!keys.allows(ex, f.get(1))) yield null;
                yield fields(target.mapCompareAndSet(
                        Objects.requireNonNull(f.get(0)), Objects.requireNonNull(f.get(1)), f.get(2), f.get(3)));
            }
            case "map-size" -> {
                var f = ComputeWire.read(body, 1);
                yield fields(target.mapSize(Objects.requireNonNull(f.get(0))));
            }
            case "map-keys" -> {
                var f = ComputeWire.read(body, 1);
                yield fields(target.mapKeys(Objects.requireNonNull(f.get(0))).toArray());
            }
            case "transact" -> {
                var f = ComputeWire.read(body, 1);
                var rows = f.getFirst()
                        .lines()
                        .limit(LegioMap.MAX_ENTRIES + 1)
                        .map(ComputeWire::update)
                        .toList();
                for (var row : rows) if (!keys.allows(ex, row.key())) yield null;
                yield fields(target.transact(rows));
            }
            default -> throw new IllegalArgumentException("Invalid operation");
        };
    }
}
