package io.fginc.legio.batch;

import io.fginc.legio.engine.Codec;
import java.io.DataInput;
import java.io.DataOutput;
import java.io.IOException;
import java.util.Objects;

/// An immutable copy of a map, made by [DurableBatches#freeze]. Its name never designates other data.
///
/// @param name application name and version, such as `portfolio/2026-12-24/v3`
/// @param map  source map, the name under which the function reads the copy
/// @param entries number of entries. Zero only for the output of a step that gave none
/// @param digest SHA-256 of the entries, in hexadecimal
public record Snapshot(String name, String map, long entries, String digest) {
    /// Rejects blank names and negative counts.
    public Snapshot {
        if (name.isBlank() || map.isBlank() || entries < 0) throw new IllegalArgumentException("Invalid snapshot");
        Objects.requireNonNull(digest, "digest");
    }

    void write(DataOutput out) throws IOException {
        out.writeUTF(name);
        out.writeUTF(map);
        out.writeLong(entries);
        out.writeUTF(digest);
    }

    static Snapshot read(DataInput in) throws IOException {
        return new Snapshot(in.readUTF(), in.readUTF(), in.readLong(), in.readUTF());
    }

    /// What the name points to: the description, the map holding this copy, and when someone last asked to
    /// keep it.
    record Header(Snapshot snapshot, String rows, long used) {
        byte[] encode() {
            return Codec.encode(out -> {
                snapshot.write(out);
                out.writeUTF(rows);
                out.writeLong(used);
            });
        }

        static Header decode(byte[] bytes) {
            return Codec.decodeExact(bytes, in -> new Header(Snapshot.read(in), in.readUTF(), in.readLong()));
        }
    }
}
