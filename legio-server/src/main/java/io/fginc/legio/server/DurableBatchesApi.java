package io.fginc.legio.server;

import com.sun.net.httpserver.HttpExchange;
import io.fginc.legio.ClusterJobs;
import io.fginc.legio.JobRefusedException;
import io.fginc.legio.LegioNode;
import io.fginc.legio.MemberContext;
import io.fginc.legio.api.Compute;
import io.fginc.legio.api.LegioException;
import io.fginc.legio.api.UnknownOutcomeException;
import io.fginc.legio.api.protocol.ServiceWire;
import io.fginc.legio.batch.Batch;
import io.fginc.legio.batch.DurableBatch;
import io.fginc.legio.batch.DurableBatches;
import io.fginc.legio.batch.FrozenCode;
import io.fginc.legio.batch.MissingArtifactException;
import io.fginc.legio.batch.Snapshot;
import io.fginc.legio.operations.ComputeLines;
import io.fginc.legio.operations.ComputeWire;
import io.fginc.legio.operations.DurableForm;
import io.fginc.legio.operations.DurableSubmissions.DurableRequest;
import io.fginc.legio.operations.DurableSubmissions.FrozenMap;
import io.fginc.legio.workflow.yaml.WorkflowFileException;
import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.zip.ZipException;

/**
 * Freezes code and maps, then accepts durable batches, for an authenticated operator. The code runs in the
 * servers: accept trusted JARs only.
 *
 * @param objects prefix of the persistent maps that keep the frozen objects
 */
record DurableBatchesApi(LegioNode node, String objects) {
    static final String VARIABLE = "LEGIO_BATCH_OBJECTS";
    static final String DEFAULT_OBJECTS = "durable-objects";
    private static final int MAX_FORM = 1 << 20;

    /** The prefix in {@code LEGIO_BATCH_OBJECTS}, or the default one. */
    static String objects(Map<String, String> env) {
        String objects = env.get(VARIABLE);
        if (objects == null || objects.isBlank()) return DEFAULT_OBJECTS;
        try {
            return new ClusterJobs.MapOutput(objects.strip(), 1).name();
        } catch (IllegalArgumentException reserved) {
            throw new IllegalArgumentException(VARIABLE + ": " + reserved.getMessage() + ", not '" + objects + "'");
        }
    }

    static boolean accepts(String operation) {
        return Set.of("code", "freeze", "submit").contains(operation);
    }

    void handle(HttpExchange ex, String operation) throws IOException {
        if (ex.getPrincipal() == null || !MapAccess.operator(ex)) {
            Http.sendError(ex, 403, "Durable batches need the operator token");
            return;
        }
        if (!ex.getRequestMethod().equals("POST")) {
            Http.sendError(ex, 405, "Expected POST");
            return;
        }
        if (MemberContext.of(node).voters().isEmpty()) {
            Http.sendError(ex, 503, "Durable batches need fixed voters: set LEGIO_CP_VOTERS");
            return;
        }
        boolean fields = "fields".equals(Http.queryParameter(ex, "format"));
        answer(ex, fields ? "text/plain" : "application/json", () -> {
            var batches = DurableBatches.on(node, objects);
            return switch (operation) {
                case "code" -> {
                    String digest = batches.freezeCode(jars(ex)).digest();
                    yield fields ? ServiceWire.fields(digest) : "{\"code\":\"" + digest + "\"}";
                }
                case "freeze" -> {
                    var copy = freeze(batches, options(ex));
                    yield fields ? ComputeWire.encode(copy) : ComputeLines.frozenMap(copy, true);
                }
                default -> {
                    var receipt = submit(batches, DurableForm.request(options(ex)));
                    yield fields ? ComputeWire.encode(receipt) : ComputeLines.receipt(receipt, true);
                }
            };
        });
    }

    @FunctionalInterface
    interface Request {
        /** Null when what it names does not exist. */
        String run() throws IOException, InterruptedException;
    }

    /** Sends the result, or the status of what refused the request: 504 when its outcome is unknown. */
    static void answer(HttpExchange ex, String mediaType, Request request) throws IOException {
        try {
            String result = request.run();
            if (result == null) Http.sendError(ex, 404, "Unknown identifier");
            else Http.send(ex, 200, result, mediaType);
        } catch (WorkflowFileException wrong) {
            Http.send(ex, 400, WorkflowsApi.problems(wrong), "application/json");
        } catch (IllegalArgumentException refused) {
            Http.sendError(ex, 400, refused.getMessage());
        } catch (ZipException | EOFException damaged) {
            Http.sendError(ex, 400, "Unreadable JAR: " + damaged.getMessage());
        } catch (MissingArtifactException absent) {
            Http.sendError(ex, 404, absent.getMessage());
        } catch (JobRefusedException refused) {
            boolean conflict = refused.reason() == JobRefusedException.Reason.CONFLICT;
            Http.sendError(ex, conflict ? 409 : 503, refused.getMessage());
        } catch (UnknownOutcomeException lost) {
            Http.sendError(ex, 504, lost.getMessage());
        } catch (IllegalStateException conflict) {
            Http.sendError(ex, 409, conflict.getMessage());
        } catch (LegioException unavailable) {
            Http.sendError(ex, 503, unavailable.getMessage());
        } catch (InterruptedException stopped) {
            Thread.currentThread().interrupt();
            Http.sendError(ex, 503, "Interrupted");
        }
    }

    /** One JAR, or several sent one after the other with their sizes in {@code sizes}. */
    private static InputStream[] jars(HttpExchange ex) {
        InputStream body = ex.getRequestBody();
        String sizes = Http.queryParameter(ex, "sizes");
        if (sizes == null) return new InputStream[] {body};
        var jars = new ArrayList<InputStream>();
        long total = 0;
        for (String size : sizes.split(",", -1)) {
            long length;
            try {
                length = Long.parseLong(size);
            } catch (NumberFormatException invalid) {
                length = -1;
            }
            if (length < 0)
                throw new IllegalArgumentException("sizes expects the bytes of each JAR, not '" + size + "'");
            jars.add(new Part(body, length));
            total += length;
        }
        String sent = ex.getRequestHeaders().getFirst("Content-Length");
        if (sent != null && !sent.equals(Long.toString(total)))
            throw new IllegalArgumentException("sizes announces " + total + " bytes, the request holds " + sent);
        return jars.toArray(InputStream[]::new);
    }

    /** The next bytes of a stream shared with the parts that follow. Closing it moves to the next part. */
    private static final class Part extends InputStream {
        private final InputStream body;
        private long left;

        Part(InputStream body, long length) {
            this.body = body;
            left = length;
        }

        @Override
        public int read() throws IOException {
            byte[] one = new byte[1];
            return read(one, 0, 1) < 0 ? -1 : one[0] & 0xff;
        }

        @Override
        public int read(byte[] bytes, int offset, int length) throws IOException {
            if (length == 0) return 0;
            if (left == 0) return -1;
            int count = body.read(bytes, offset, (int) Math.min(length, left));
            if (count < 0) throw new EOFException("the request ends before the last JAR");
            left -= count;
            return count;
        }

        @Override
        public void close() throws IOException {
            body.skipNBytes(left);
            left = 0;
        }
    }

    static List<DurableForm.Option> options(HttpExchange ex) throws IOException {
        byte[] bytes = ex.getRequestBody().readNBytes(MAX_FORM + 1);
        if (bytes.length > MAX_FORM) throw new IllegalArgumentException("The request exceeds 1 MiB");
        return DurableForm.parse(new String(bytes, StandardCharsets.UTF_8).strip());
    }

    private static FrozenMap freeze(DurableBatches batches, List<DurableForm.Option> options)
            throws InterruptedException {
        var values = new HashMap<String, String>();
        for (var option : options) values.put(option.key(), option.value());
        String map = values.remove("map");
        String name = values.remove("name");
        if (map == null || name == null || !values.isEmpty() || options.size() != 2)
            throw new IllegalArgumentException("Expected map and name");
        Snapshot copy = batches.freeze(name, map);
        return new FrozenMap(copy.name(), copy.map(), copy.entries(), copy.digest());
    }

    private static Compute.Receipt submit(DurableBatches batches, DurableRequest request) throws InterruptedException {
        var code = new FrozenCode(request.code());
        var limits = request.limits();
        var function = batches.function(code, request.className(), request.parameters());
        var batch = new DurableBatch<>(
                        request.start(),
                        request.end(),
                        function,
                        code,
                        new Batch.Credits(limits.packets(), limits.bytes(), limits.packetBytes()),
                        request.outputMap())
                .reading(request.sources().stream().map(batches::snapshot).toArray(Snapshot[]::new))
                .readableBy(request.readers().toArray(String[]::new))
                .controlledBy(request.controllers().toArray(String[]::new))
                .retainResultFor(request.retention());
        var receipt = batches.submit(request.id(), batch);
        return new Compute.Receipt(
                receipt.id(), receipt.definition(), receipt.acceptedAt().toString(), receipt.created());
    }
}
