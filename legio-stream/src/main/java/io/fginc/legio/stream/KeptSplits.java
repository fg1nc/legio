package io.fginc.legio.stream;

import io.fginc.legio.engine.Fields;
import io.fginc.legio.spi.BoundedInput;
import io.fginc.legio.stream.api.StreamRuntime;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * The splits of a stream job as first listed, by id, kept in {@value StreamService#JOBS} under
 * {@code splits/<id>}. A split's bytes are fixed by its first listing: a source whose start depends
 * on the moment it is listed (a topic read from its newest message) starts at the same place in
 * every generation, even one deployed before the first checkpoint.
 *
 * @param bytes the encoded split, by split id, in the order first listed
 */
record KeptSplits(Map<String, byte[]> bytes) {

    private static final int VERSION = 1;

    KeptSplits {
        bytes = Collections.unmodifiableMap(new LinkedHashMap<>(bytes));
    }

    static KeptSplits none() {
        return new KeptSplits(Map.of());
    }

    /**
     * The splits listed now, each with its kept bytes when it was listed before, and the splits to
     * keep from now on: those kept plus the ones listed for the first time.
     */
    Merged merge(List<StreamRuntime.Split> listed) {
        Map<String, byte[]> kept = new LinkedHashMap<>(bytes);
        List<StreamRuntime.Split> splits = new ArrayList<>(listed.size());
        boolean added = false;
        for (StreamRuntime.Split split : listed) {
            byte[] first = kept.get(split.id());
            if (first == null) {
                kept.put(split.id(), split.bytes());
                added = true;
                splits.add(split);
            } else {
                splits.add(new StreamRuntime.Split(split.id(), split.preferred(), first));
            }
        }
        return new Merged(List.copyOf(splits), new KeptSplits(kept), added);
    }

    /**
     * @param splits the splits to deploy
     * @param kept   what to keep from now on
     * @param added  whether {@code kept} holds splits that were not kept yet
     */
    record Merged(List<StreamRuntime.Split> splits, KeptSplits kept, boolean added) {}

    byte[] encode() {
        ByteArrayOutputStream buffer = new ByteArrayOutputStream();
        try (DataOutputStream out = new DataOutputStream(buffer)) {
            out.writeByte(VERSION);
            out.writeInt(bytes.size());
            for (Map.Entry<String, byte[]> e : bytes.entrySet()) {
                out.writeUTF(e.getKey());
                Fields.writeBytes(out, e.getValue());
            }
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        return buffer.toByteArray();
    }

    static KeptSplits decode(byte[] encoded) {
        try (DataInputStream in = new BoundedInput(encoded)) {
            int version = in.readByte();
            if (version != VERSION) {
                throw new IOException("Unknown kept splits version " + version);
            }
            int n = BoundedInput.count(in, 6);
            Map<String, byte[]> bytes = new LinkedHashMap<>();
            for (int i = 0; i < n; i++) {
                String id = in.readUTF();
                byte[] split = Fields.readBytes(in);
                if (split == null) {
                    throw new IOException("Split " + id + " without bytes");
                }
                bytes.put(id, split);
            }
            return new KeptSplits(bytes);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }
}
