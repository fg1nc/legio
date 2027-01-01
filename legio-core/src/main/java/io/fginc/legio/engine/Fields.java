package io.fginc.legio.engine;

import io.fginc.legio.Member;
import io.fginc.legio.spi.BoundedInput;
import io.fginc.legio.spi.Expiry;
import io.fginc.legio.spi.ServiceDirectory.Capability;
import io.fginc.legio.spi.Versioned;
import java.io.DataInput;
import java.io.DataOutput;
import java.io.IOException;
import java.io.InputStream;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

/**
 * Encoding of the field types messages share. Nullable fields carry a presence flag.
 *
 * <p>Until Legio is first released, message formats may change freely: a cluster runs a single
 * version (see "Formats and versions" in docs/ARCHITECTURE.md).
 */
public abstract class Fields {
    @FunctionalInterface
    public interface Reader<T> {
        T read(DataInput in) throws IOException;
    }

    protected Fields() {}

    /**
     * Reads a field appended to an existing message, or returns {@code absent} when the body ends
     * before it: the sender is of a generation that did not write it. {@code absent} must mean what
     * that generation did. Valid only at the end of a body, after every field the previous
     * generation wrote, and on the input a {@link Reader} receives (an in-memory body).
     */
    public static <T> T appended(DataInput in, Reader<T> field, T absent) throws IOException {
        if (!(in instanceof InputStream body)) {
            throw new IllegalArgumentException("Appended fields are read from an in-memory message body");
        }
        return body.available() > 0 ? field.read(in) : absent;
    }

    /**
     * A refusal can come from an application exception with an absent or unbounded message.
     * Keep the same limit as Failure, well below writeUTF's 65,535 modified UTF-8 bytes.
     * Preserve the empty string, which signals a retryable response on some paths.
     */
    public static String refusal(String reason) {
        if (reason == null) return "request refused";
        int limit = 4000;
        if (reason.length() <= limit) return reason;
        if (Character.isHighSurrogate(reason.charAt(limit - 1))) limit--;
        return reason.substring(0, limit);
    }

    public static void writeBytes(DataOutput out, byte[] b) throws IOException {
        if (b == null) {
            out.writeInt(-1);
        } else {
            out.writeInt(b.length);
            out.write(b);
        }
    }

    /**
     * Reads a byte array written by {@link #writeBytes}: {@code null} for length {@code -1}. On a
     * {@link BoundedInput}, a length beyond the bytes left is refused before any allocation.
     */
    public static byte[] readBytes(DataInput in) throws IOException {
        int n = in.readInt();
        if (n == -1) {
            return null;
        }
        byte[] b = new byte[BoundedInput.checked(in, n, 1)];
        in.readFully(b);
        return b;
    }

    /// Stable order for plans compared by their encoded bytes. A SWIM advertisement
    /// fits at most 256 contracts (one-letter name, '@', version and separator).
    public static void writeCapabilities(DataOutput out, Set<Capability> requirements) throws IOException {
        if (requirements.size() > 256) throw new IOException("Too many required capabilities");
        out.writeInt(requirements.size());
        var order = Comparator.comparing(Capability::name).thenComparingInt(Capability::version);
        for (Capability capability : requirements.stream().sorted(order).toList()) {
            out.writeUTF(capability.name());
            out.writeInt(capability.version());
        }
    }

    /// Reject malformed or repeated requirements before a worker opens a connector.
    public static Set<Capability> readCapabilities(DataInput in) throws IOException {
        int count = BoundedInput.count(in, 7);
        if (count > 256) throw new IOException("Too many required capabilities");
        if (count == 0) return Set.of();
        var result = new HashSet<Capability>();
        try {
            for (int i = 0; i < count; i++) {
                var capability = new Capability(in.readUTF(), in.readInt());
                if (!result.add(capability)) throw new IOException("Duplicate capability " + capability);
            }
        } catch (IllegalArgumentException invalid) {
            throw new IOException("Malformed capability", invalid);
        }
        return Set.copyOf(result);
    }

    public static void writeMembers(DataOutput out, List<Member> members) throws IOException {
        out.writeInt(members.size());
        for (Member m : members) {
            writeMember(out, m);
        }
    }

    public static List<Member> readMembers(DataInput in) throws IOException {
        int n = BoundedInput.count(in, 1);
        List<Member> list = new ArrayList<>(n);
        for (int i = 0; i < n; i++) {
            list.add(readMember(in));
        }
        return List.copyOf(list);
    }

    public static void writeMember(DataOutput out, Member m) throws IOException {
        out.writeBoolean(m != null);
        if (m != null) {
            out.writeUTF(m.uuid());
            out.writeUTF(m.host());
            out.writeInt(m.port());
            out.writeBoolean(m.lite());
        }
    }

    public static Member readMember(DataInput in) throws IOException {
        if (!in.readBoolean()) return null;
        try {
            return new Member(in.readUTF(), in.readUTF(), in.readInt(), in.readBoolean());
        } catch (IllegalArgumentException invalid) {
            throw new IOException("Malformed member", invalid);
        }
    }
    /** Value, timestamp, writer, then the expiry: a flag byte (1 = time to live, 2 = max idle) and the set fields. */
    public static void writeVersioned(DataOutput out, Versioned v) throws IOException {
        writeBytes(out, v.value());
        out.writeLong(v.timestamp());
        out.writeUTF(v.writer());
        Expiry e = v.expiry();
        int flags = (e.expiresAtMillis() != 0 ? 1 : 0) | (e.maxIdleMillis() != 0 ? 2 : 0);
        out.writeByte(flags);
        if (e.expiresAtMillis() != 0) {
            out.writeLong(e.expiresAtMillis());
        }
        if (e.maxIdleMillis() != 0) {
            out.writeLong(e.maxIdleMillis());
        }
    }

    public static Versioned readVersioned(DataInput in) throws IOException {
        byte[] value = readBytes(in);
        long timestamp = in.readLong();
        String writer = in.readUTF();
        int flags = in.readByte();
        Expiry expiry = flags == 0
                ? Expiry.NONE
                : new Expiry((flags & 1) != 0 ? in.readLong() : 0, (flags & 2) != 0 ? in.readLong() : 0);
        return new Versioned(value, timestamp, writer, expiry);
    }
}
