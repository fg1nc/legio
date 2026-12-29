package io.fginc.legio.dataset;

import io.fginc.legio.compute.protocol.Messenger;
import io.fginc.legio.compute.protocol.PaidCompute;
import io.fginc.legio.dataset.api.DatasetOptions;
import io.fginc.legio.engine.EngineHost;
import io.fginc.legio.spi.Clock;
import io.fginc.legio.spi.ServiceDirectory.Capability;
import java.util.List;
import java.util.concurrent.Executor;

/// Binds a Dataset engine to the local compute service and its own shuffle store.
public final class DatasetProvider implements EngineHost.Provider {
    private DatasetService engine;
    private Messenger messenger;
    private int maxReplyBytes;
    private SortedShuffleStore store;

    @Override
    public Capability capability() {
        return io.fginc.legio.dataset.api.Datasets.SERVICE;
    }

    @Override
    public List<Capability> requires() {
        return List.of(io.fginc.legio.ClusterExecutor.SERVICE);
    }

    @Override
    public DatasetService bind(EngineHost host, List<EngineHost.Engine> dependencies) {
        maxReplyBytes = host.maxItemBytes();
        messenger = new Messenger(host, capability());
        store = new SortedShuffleStore(
                host.config().options().get(DatasetOptions.SHUFFLE_DIR),
                host.config().options().get(DatasetOptions.SHUFFLE_MEMORY));
        engine = new DatasetService(
                host.config(),
                host.clock(),
                host.scheduler(),
                host.membership(),
                host.partitions(),
                host.data(),
                host.maps(),
                host.registry(),
                (PaidCompute) dependencies.getFirst(),
                messenger,
                store,
                new LocalityPlacement(),
                host.random(),
                host.format());
        return engine;
    }

    @Override
    public void start(Clock clock, Executor executor) {
        engine.registerHandlers();
        engine.start();
    }

    @Override
    public byte[] handle(Request request) {
        if (request.operation().startsWith(io.fginc.legio.dataset.client.protocol.DatasetWire.PREFIX))
            return DatasetSubmission.handle(engine, request, maxReplyBytes);
        if (request.operation().equals("count")) {
            try {
                var in = new io.fginc.legio.spi.BoundedInput(request.payload());
                String map = in.readUTF();
                if (in.remaining() != 0) throw new IllegalArgumentException("Trailing count payload");
                var count = engine.count(map);
                try {
                    long value = engine.scheduler().await(count, request.timeout());
                    return java.nio.ByteBuffer.allocate(Long.BYTES)
                            .putLong(value)
                            .array();
                } finally {
                    count.cancel(true);
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new io.fginc.legio.api.LegioException("Count interrupted", e);
            } catch (java.io.IOException
                    | java.util.concurrent.ExecutionException
                    | java.util.concurrent.TimeoutException e) {
                throw new io.fginc.legio.api.LegioException("Cannot count map", e);
            }
        }
        return messenger.handle(request);
    }

    @Override
    public boolean busy() {
        return engine.busy();
    }

    @Override
    public void close() {
        try {
            engine.stop();
        } finally {
            store.close();
        }
    }
}
