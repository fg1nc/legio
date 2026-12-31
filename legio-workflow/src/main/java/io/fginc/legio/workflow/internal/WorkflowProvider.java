package io.fginc.legio.workflow.internal;

import io.fginc.legio.LegioNode;
import io.fginc.legio.MemberContext;
import io.fginc.legio.batch.Batch;
import io.fginc.legio.coordination.Mandates;
import io.fginc.legio.engine.EngineHost;
import io.fginc.legio.spi.ServiceDirectory.Capability;
import io.fginc.legio.workflow.Workflows;
import java.time.Duration;
import java.util.List;
import java.util.Objects;

/// The private registry of the workflows, and the watch that finds one without a conductor.
public final class WorkflowProvider implements EngineHost.Provider, MemberContext.Attachment {
    public static final Capability SERVICE = new Capability("workflow", 1);
    /// Answers with the workflows of the cluster, as JSON, whatever their objects.
    public static final String LIST = "workflow-list-v1";
    /// Answers with the history of the workflow named by the payload, as JSON. With nothing if it is unknown.
    ///
    /// Neither answer holds a value, a parameter or the message of an exception. Check the rights of whoever
    /// asks before showing them.
    public static final String HISTORY = "workflow-history-v1";

    private static final Duration SCAN = Duration.ofSeconds(1);

    private EngineHost host;
    private Mandates mandates;
    private LegioNode node;
    private Conducting conducting;

    @Override
    public Capability capability() {
        return SERVICE;
    }

    @Override
    public List<Capability> requires() {
        return List.of(Batch.COORDINATION);
    }

    @Override
    public EngineHost.Engine bind(EngineHost host, List<EngineHost.Engine> dependencies) {
        var registry = host.registry().orElseThrow(() -> new IllegalStateException("Workflows need fixed CP voters"));
        this.host = host;
        mandates = new Mandates(registry, host.membership().self().uuid());
        // Reading the field loads the class, which then serves the factory.
        Objects.requireNonNull(Workflows.COORDINATION);
        conducting = Conducting.Holder.factory.apply(this);
        return this;
    }

    @Override
    public List<?> attach(LegioNode member) {
        node = member;
        return List.of();
    }

    @Override
    public void joined() {
        host.scheduler().repeat(SCAN, conducting::scan);
    }

    public EngineHost host() {
        return host;
    }

    public Mandates mandates() {
        return mandates;
    }

    /// {@return the member, once attached}
    public LegioNode node() {
        return node;
    }

    public Conducting conducting() {
        return conducting;
    }

    @Override
    public byte[] handle(Request request) {
        return conducting.answer(request.operation(), request.payload());
    }

    @Override
    public void close() {
        if (conducting != null) conducting.close();
    }
}
