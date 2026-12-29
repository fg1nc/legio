package io.fginc.legio.compute;

import io.fginc.legio.Member;
import io.fginc.legio.compute.protocol.BatchProgress;
import io.fginc.legio.compute.protocol.Messenger;
import io.fginc.legio.compute.protocol.WorkerCapacity;
import io.fginc.legio.engine.Codec;
import io.fginc.legio.engine.EngineHost;
import io.fginc.legio.spi.Clock;
import io.fginc.legio.spi.ServiceDirectory.Capability;
import java.io.DataInput;
import java.util.List;
import java.util.concurrent.Executor;

/// One bounded task executor per explicitly configured member.
public final class ComputeProvider implements EngineHost.Provider {
    private EngineHost.Membership membership;
    private ComputeService engine;
    private Messenger messenger;

    @Override
    public Capability capability() {
        return io.fginc.legio.ClusterExecutor.SERVICE;
    }

    @Override
    public ComputeService bind(EngineHost host, List<EngineHost.Engine> dependencies) {
        membership = host.membership();
        messenger = new Messenger(host, capability());
        engine = new ComputeService(
                host.config(),
                host.clock(),
                host.scheduler(),
                host.membership(),
                host.partitions(),
                host.data(),
                messenger);
        return engine;
    }

    @Override
    public void start(Clock clock, Executor executor) {
        engine.registerHandlers();
    }

    @Override
    public byte[] handle(Request request) {
        // The results endpoint shares the codec, but accepts only replies to submissions.
        if (!membership.supports(java.util.Set.of(capability()))
                && !request.operation().equals(Integer.toString(ComputeMessages.TaskResult.TYPE.id()))) {
            throw new IllegalArgumentException("Only task results are accepted");
        }
        if (BatchProgress.OPERATION.equals(request.operation())) {
            if (request.payload().length != 0) throw new IllegalArgumentException("Expected empty batch request");
            return engine.batches().snapshot();
        }
        if (WorkerCapacity.LEGACY_OPERATION.equals(request.operation())) {
            if (request.payload().length != 0) throw new IllegalArgumentException("Expected empty capacity request");
            return new byte[] {(byte) (engine.hasFreeSlot(null) ? 1 : 0)};
        }
        if (WorkerCapacity.OPERATION.equals(request.operation())) {
            String payer = Codec.decodeExact(request.payload(), DataInput::readUTF);
            return new byte[] {(byte) (engine.hasFreeSlot(payer) ? 1 : 0)};
        }
        return messenger.handle(request);
    }

    @Override
    public void memberRestarted(Member member) {
        engine.memberRestarted(member);
    }

    @Override
    public void viewChanged() {
        engine.viewChanged();
    }

    @Override
    public boolean busy() {
        return engine.busy();
    }

    @Override
    public void close() {
        engine.stop();
    }
}
