package io.fginc.legio.coordination;

import io.fginc.legio.engine.Codec;
import io.fginc.legio.engine.EngineHost;
import io.fginc.legio.engine.Fields;
import java.util.List;
import java.util.Objects;

/// Exclusive ownership of an engine's work. The exact record, including its mandate and
/// revision, is the precondition of every write. A timeout is an unknown outcome.
/// Re-read the record before trying again. A null write result means another decision won.
public final class Mandates {
    private final EngineHost.Registry registry;
    private final String self;

    /// @param registry private linearizable registry of this engine
    /// @param self local member ID
    public Mandates(EngineHost.Registry registry, String self) {
        this.registry = Objects.requireNonNull(registry);
        this.self = Objects.requireNonNull(self);
    }

    /// The plan reference never changes. A terminal record cannot be reopened.
    public record Entry(
            String id, String plan, String owner, long mandate, long revision, boolean active, byte[] checkpoint) {
        public Entry {
            checkpoint = checkpoint.clone();
        }

        @Override
        public byte[] checkpoint() {
            return checkpoint.clone();
        }

        private byte[] encode() {
            return Codec.encode(out -> {
                out.writeUTF(plan);
                out.writeUTF(owner);
                out.writeLong(mandate);
                out.writeLong(revision);
                out.writeBoolean(active);
                Fields.writeBytes(out, checkpoint);
            });
        }
    }

    /// Lists only pending work during recovery, or the whole catalog for monitoring.
    public List<String> ids(boolean activeOnly) {
        return registry.keys(activeOnly);
    }

    /// Linearizable read. An absent key has no mandate.
    public Entry read(String id) {
        byte[] value = registry.read(id);
        return value == null
                ? null
                : Codec.decode(
                        value,
                        in -> new Entry(
                                id,
                                in.readUTF(),
                                in.readUTF(),
                                in.readLong(),
                                in.readLong(),
                                in.readBoolean(),
                                Fields.readBytes(in)));
    }

    /// Accepts the first submission under this ID.
    public Entry create(String id, String plan, byte[] checkpoint) {
        return write(null, new Entry(id, plan, self, 1, 1, true, checkpoint));
    }

    /// Acquires a fresh mandate and records the engine's renewed lease with its progress.
    public Entry claim(Entry previous, byte[] checkpoint) {
        return claim(previous, checkpoint, false);
    }

    /// The new owner may also close the job atomically, for example on remote cancellation.
    public Entry claim(Entry previous, byte[] checkpoint, boolean terminal) {
        if (!previous.active()) return null;
        return write(
                previous,
                new Entry(
                        previous.id(),
                        previous.plan(),
                        self,
                        Math.incrementExact(previous.mandate()),
                        Math.incrementExact(previous.revision()),
                        !terminal,
                        checkpoint));
    }

    /// Publishes progress or a final outcome under the current mandate, in one decision.
    public Entry publish(Entry previous, byte[] checkpoint, boolean terminal) {
        if (!previous.active() || !self.equals(previous.owner())) return null;
        return write(
                previous,
                new Entry(
                        previous.id(),
                        previous.plan(),
                        self,
                        previous.mandate(),
                        Math.incrementExact(previous.revision()),
                        !terminal,
                        checkpoint));
    }

    /// Erases a record in the state read, whoever owns it. Its ID can then be created again, with a plan
    /// that never served under it: an owner that missed the change must not recognize its own record.
    ///
    /// @return false if another decision won
    public boolean forget(Entry previous) {
        return registry.compareAndSet(previous.id(), previous.encode(), null, false);
    }

    private Entry write(Entry expected, Entry next) {
        return registry.compareAndSet(
                        next.id(), expected == null ? null : expected.encode(), next.encode(), next.active())
                ? next
                : null;
    }
}
