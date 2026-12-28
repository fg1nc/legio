package io.fginc.legio.raft;

import io.fginc.legio.api.LegioException;
import io.fginc.legio.engine.Codec;
import io.fginc.legio.engine.EngineHost;
import io.fginc.legio.engine.Fields;
import io.fginc.legio.spi.BoundedInput;
import io.fginc.legio.spi.ConsensusGroup;
import io.fginc.legio.spi.ServiceScheduler;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeoutException;
import java.util.function.Supplier;

/// Opaque records for one service. The registry works on fixed voters without user CP structures.
record EngineRegistry(Client client, String service) implements EngineHost.Registry {
    static final String GROUP = "legio.engines";

    record Client(ConsensusGroup group, ServiceScheduler scheduler, Duration timeout, Supplier<String> ids) {
        byte[] invoke(boolean write, byte[] request) {
            for (int attempt = 0; ; attempt++) {
                try {
                    return scheduler.await(
                            write ? group.submit(request) : group.query(request), timeout.multipliedBy(2));
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new LegioException("Engine registry operation interrupted", e);
                } catch (ExecutionException | TimeoutException e) {
                    Throwable failure = e instanceof ExecutionException ? e.getCause() : e;
                    if (failure instanceof LegioException refused && failure instanceof ConsensusGroup.Refused)
                        throw refused;
                    if (attempt == 2) throw new LegioException("Engine registry operation failed", failure);
                    if (write && attempt == 0) {
                        request = request.clone();
                        request[0] = RegistryMachine.RETRY;
                    }
                }
            }
        }
    }

    @Override
    public byte[] read(String id) {
        byte[] request = Codec.encode(out -> {
            out.writeByte(RegistryMachine.READ);
            out.writeUTF(service);
            out.writeUTF(id);
        });
        return Codec.decodeExact(client.invoke(false, request), Fields::readBytes);
    }

    @Override
    public boolean compareAndSet(String id, byte[] expected, byte[] value, boolean active) {
        String operation = client.ids().get();
        byte[] request = Codec.encode(out -> {
            out.writeByte(RegistryMachine.UPDATE);
            out.writeUTF(operation);
            out.writeUTF(service);
            out.writeUTF(id);
            Fields.writeBytes(out, expected);
            Fields.writeBytes(out, value);
            out.writeBoolean(active);
        });
        return switch (client.invoke(true, request)[0]) {
            case RegistryMachine.APPLIED -> true;
            case RegistryMachine.CONFLICT -> false;
            default -> throw new LegioException("Unknown outcome of registry update " + operation);
        };
    }

    @Override
    public List<String> keys(boolean activeOnly) {
        byte[] request = Codec.encode(out -> {
            out.writeByte(RegistryMachine.KEYS);
            out.writeUTF(service);
            out.writeBoolean(activeOnly);
        });
        return Codec.decodeExact(client.invoke(false, request), in -> {
            int count = BoundedInput.count(in, 2);
            var ids = new ArrayList<String>(count);
            for (int i = 0; i < count; i++) ids.add(in.readUTF());
            return List.copyOf(ids);
        });
    }
}
