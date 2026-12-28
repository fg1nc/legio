package io.fginc.legio.dataset.api;

import io.fginc.legio.Member;
import io.fginc.legio.spi.BoundedInput;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.List;

/**
 * The records of a {@link JobPlan.SliceInput} that carry the splits of an external source: each is
 * the split's bytes behind a small header naming the members that would rather read it. Placement
 * reads the header ({@link #preferred(JobPlan.Stage, int, Collection)}); the runtime reads the
 * split ({@link #payload}). A record without the header names no member.
 *
 * <p>Layout: an 8-byte marker, the number of names (unsigned short), each name (modified UTF-8),
 * then the split's bytes.
 */
public final class SplitRecords {

    /** "LGSPLIT1": unlikely at the start of the bytes of an element. */
    private static final byte[] MARKER = {'L', 'G', 'S', 'P', 'L', 'I', 'T', '1'};

    private SplitRecords() {}

    /** A record of {@code split}, read best on the members named in {@code preferred}. */
    public static byte[] frame(List<String> preferred, byte[] split) {
        ByteArrayOutputStream buffer = new ByteArrayOutputStream(split.length + 16);
        try (DataOutputStream out = new DataOutputStream(buffer)) {
            out.write(MARKER);
            out.writeShort(Math.min(preferred.size(), 0xFFFF));
            for (String name : preferred.subList(0, Math.min(preferred.size(), 0xFFFF))) {
                out.writeUTF(name);
            }
            out.write(split);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        return buffer.toByteArray();
    }

    /** The split's bytes of {@code record}; {@code record} itself when it has no header. */
    public static byte[] payload(byte[] record) {
        if (!framed(record)) {
            return record;
        }
        try {
            DataInputStream in = new BoundedInput(record);
            in.skipNBytes(MARKER.length);
            int names = in.readUnsignedShort();
            for (int i = 0; i < names; i++) {
                in.readUTF();
            }
            return in.readAllBytes();
        } catch (IOException e) {
            throw new IllegalArgumentException("Malformed split record", e);
        }
    }

    /** The member names in the header of {@code record}, best first; none without a header. */
    public static List<String> names(byte[] record) {
        if (!framed(record)) {
            return List.of();
        }
        try {
            DataInputStream in = new BoundedInput(record);
            in.skipNBytes(MARKER.length);
            int count = in.readUnsignedShort();
            List<String> names = new ArrayList<>(count);
            for (int i = 0; i < count; i++) {
                names.add(in.readUTF());
            }
            return names;
        } catch (IOException e) {
            return List.of();
        }
    }

    /**
     * The members of {@code alive} that partition {@code partition} of {@code stage} would rather run
     * on, best first: those its split records name by uuid, {@code host:port} or host.
     */
    public static List<Member> preferred(JobPlan.Stage stage, int partition, Collection<Member> alive) {
        List<Member> chosen = new ArrayList<>();
        for (JobPlan.Input input : stage.inputs()) {
            if (!(input instanceof JobPlan.SliceInput(List<List<byte[]>> slices)) || partition >= slices.size()) {
                continue;
            }
            for (byte[] record : slices.get(partition)) {
                for (String name : names(record)) {
                    for (Member m : alive) {
                        if (!chosen.contains(m) && matches(m, name)) {
                            chosen.add(m);
                        }
                    }
                }
            }
        }
        return chosen;
    }

    private static boolean matches(Member member, String name) {
        return member.uuid().equals(name)
                || (member.host() + ":" + member.port()).equals(name)
                || member.host().equals(name);
    }

    private static boolean framed(byte[] record) {
        return record != null
                && record.length >= MARKER.length + 2
                && Arrays.equals(record, 0, MARKER.length, MARKER, 0, MARKER.length);
    }
}
