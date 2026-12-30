package io.fginc.legio.workflow;

import io.fginc.legio.LegioNode;
import io.fginc.legio.MemberContext;
import io.fginc.legio.MemberContext.Formats;
import io.fginc.legio.batch.FrozenCode;
import io.fginc.legio.batch.protocol.ParentBatches;
import io.fginc.legio.dataset.client.protocol.StageCode;
import io.fginc.legio.spi.Serializer;
import io.fginc.legio.workflow.internal.WorkflowProvider;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.concurrent.Callable;

/// The frozen classes of a workflow as the datasets of its steps see them. It finds every class, resource and
/// service where [ParentBatches#loader] does, and tells each stage where to find them on another member.
final class StepClasses extends ClassLoader implements StageCode.Planner {
    private final Reference code;
    private final Serializer format;

    /// @param frozen loader given by [ParentBatches#loader]
    private StepClasses(ClassLoader frozen, Reference code, Serializer format) {
        super("legio-step", frozen);
        this.code = code;
        this.format = format;
    }

    /// For the member that plans, whose formats the step then uses everywhere.
    ///
    /// @param frozen classes already verified
    static StepClasses planning(
            MemberContext member,
            ParentBatches batches,
            String workflow,
            String objects,
            String code,
            ClassLoader frozen) {
        var formats = batches.formats(frozen);
        var reference = new Reference(
                objects,
                workflow,
                code,
                new TreeMap<>(formats.types()),
                new TreeSet<>(formats.codecs()),
                formats.javaSerialization());
        return new StepClasses(frozen, reference, member.serializer(formats, frozen));
    }

    /// {@return the classes of the step this thread computes}
    static StepClasses current() {
        return (StepClasses) Thread.currentThread().getContextClassLoader();
    }

    /// Reads and writes with the frozen classes the bytes the maps store.
    Serializer format() {
        return format;
    }

    @Override
    public StageCode code() {
        return code;
    }

    /// None: these classes are not deployed.
    @Override
    public String application() {
        return null;
    }

    @Override
    public <T> T run(Callable<T> action) throws Exception {
        var thread = Thread.currentThread();
        var previous = thread.getContextClassLoader();
        thread.setContextClassLoader(this);
        try {
            return action.call();
        } finally {
            thread.setContextClassLoader(previous);
        }
    }

    /// What travels with each stage.
    ///
    /// @param objects prefix of the maps of the frozen objects
    /// @param code SHA-256 of the frozen code
    /// @param types see [Formats]
    record Reference(
            String objects,
            String workflow,
            String code,
            TreeMap<String, Integer> types,
            TreeSet<String> codecs,
            boolean javaSerialization)
            implements StageCode {
        @Override
        public Opened open(LegioNode member) throws Exception {
            var provider = MemberContext.of(member).engine(WorkflowProvider.class);
            if (provider == null) {
                throw new IllegalStateException("Enable Workflows.COORDINATION on every member that computes");
            }
            var conductors = (Conductors) provider.conducting();
            var classes = ParentBatches.confirmed(() -> conductors.opened(this));
            return new Opened(classes, classes.format);
        }

        StepClasses load(MemberContext member, ParentBatches batches) {
            var frozen = batches.loader(new FrozenCode(code));
            return new StepClasses(
                    frozen, this, member.serializer(new Formats(types, codecs, javaSerialization), frozen));
        }
    }
}
