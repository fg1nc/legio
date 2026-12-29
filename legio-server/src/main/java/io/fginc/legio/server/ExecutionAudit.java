package io.fginc.legio.server;

import io.fginc.legio.ClusterJobs.ExecutionEvent;
import io.fginc.legio.LegioNode;
import io.fginc.legio.MemberInfo;
import io.fginc.legio.server.spi.AdminAction;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.UUID;
import java.util.function.BiConsumer;
import org.slf4j.LoggerFactory;

/** Local observations are independent of request authentication, HTTP status and the administration log. */
final class ExecutionAudit implements BiConsumer<UUID, ExecutionEvent> {
    private final String member;
    private final long generation;
    private final Map<String, BiConsumer<AdminAction, UUID>> sinks;

    ExecutionAudit(LegioNode node, Map<String, BiConsumer<AdminAction, UUID>> sinks) {
        var local = node.info().members().stream()
                .filter(MemberInfo::local)
                .findFirst()
                .orElseThrow();
        member = local.member().uuid();
        generation = local.generation();
        this.sinks = new LinkedHashMap<>(sinks);
    }

    @Override
    public void accept(UUID id, ExecutionEvent event) {
        String result = switch (event) {
            case SUBMITTED -> "submitted";
            case SUCCEEDED -> "succeeded";
            case FAILED -> "failed";
            case CANCELLED -> "cancelled";
            case UNKNOWN -> "unknown";
        };
        var action = new AdminAction(Instant.now(), member, generation, "", "cluster", "compute.execution", result, 0);
        sinks.forEach((name, sink) -> {
            try {
                sink.accept(action, id);
            } catch (RuntimeException | LinkageError | AssertionError e) {
                // Keep failures local. The exception message might itself contain confidential data.
                LoggerFactory.getLogger(ExecutionAudit.class)
                        .warn(
                                "Extension {} missed an execution event: {}",
                                name,
                                e.getClass().getName());
            }
        });
    }
}
