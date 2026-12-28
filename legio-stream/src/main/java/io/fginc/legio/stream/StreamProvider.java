package io.fginc.legio.stream;

import io.fginc.legio.compute.protocol.Messenger;
import io.fginc.legio.engine.EngineHost;
import io.fginc.legio.spi.Clock;
import io.fginc.legio.spi.ServiceDirectory.Capability;
import io.fginc.legio.stream.api.StreamOptions;
import io.fginc.legio.stream.api.Streams;
import java.util.List;
import java.util.concurrent.Executor;

/// Runs subtasks and coordinates checkpoints only on explicitly configured stream workers.
public final class StreamProvider implements EngineHost.Provider {
    private StreamService engine;
    private CheckpointService checkpoints;
    private Messenger messenger;
    private int maxReplyBytes;

    @Override
    public Capability capability() {
        return Streams.SERVICE;
    }

    @Override
    public StreamService bind(EngineHost host, List<EngineHost.Engine> dependencies) {
        maxReplyBytes = host.maxItemBytes();
        messenger = new Messenger(host, capability());
        StreamRegistry registry = host.registry()
                .map(store -> new StreamRegistry(store, host.membership().self().uuid(), host.maps(), host.format()))
                .orElse(null);
        checkpoints = new CheckpointService(
                host.config().options().get(StreamOptions.CHECKPOINT_INTERVAL),
                host.config().options().get(StreamOptions.CHECKPOINT_TIMEOUT),
                host.config().operationTimeout(),
                host.clock(),
                host.scheduler(),
                host.membership(),
                host.maps(),
                messenger,
                host.format(),
                registry);
        engine = new StreamService(
                host.config(),
                host.clock(),
                host.scheduler(),
                host.membership(),
                host.maps(),
                messenger,
                checkpoints,
                host.random(),
                host.format(),
                registry);
        return engine;
    }

    @Override
    public void start(Clock clock, Executor executor) {
        checkpoints.registerHandlers();
        engine.registerHandlers();
        checkpoints.start();
        engine.start();
    }

    @Override
    public byte[] handle(Request request) {
        if (request.operation().startsWith(io.fginc.legio.stream.client.protocol.StreamWire.PREFIX))
            return StreamSubmission.handle(engine, request, maxReplyBytes);
        return messenger.handle(request);
    }

    @Override
    public boolean busy() {
        return engine.busy() || checkpoints.busy();
    }

    @Override
    public void close() {
        engine.stop();
        checkpoints.stop();
    }
}
