package io.fginc.legio.batch.internal;

import io.fginc.legio.LegioNode;
import io.fginc.legio.engine.Codec;
import io.fginc.legio.engine.EngineHost;
import io.fginc.legio.spi.BoundedInput;
import java.util.ArrayList;
import java.util.List;

/// What a member answers when asked whether it keeps some maps on disk.
///
/// @param environment its versions, as [#running] gives them
/// @param lacks why it could lose an acknowledged write, or null
public record DiskAnswer(String environment, String lacks) {
    public static final String OPERATION = "disk-profile-v1";

    /// Legio version and major Java version of this member. A batch computes with one pair from end to end.
    public static String running() {
        String version = LegioNode.class.getPackage().getImplementationVersion();
        return "Legio " + (version == null ? "dev" : version) + " on Java "
                + Runtime.version().feature();
    }

    /// @param maps maps to keep, none for a member that only computes
    public static byte[] question(List<String> maps) {
        return Codec.encode(out -> {
            out.writeInt(maps.size());
            for (String map : maps) out.writeUTF(map);
        });
    }

    static byte[] answer(EngineHost.Settings settings, byte[] question) {
        var maps = Codec.decodeExact(question, in -> {
            var names = new ArrayList<String>();
            for (int i = BoundedInput.count(in, 2); i > 0; i--) names.add(in.readUTF());
            return names;
        });
        String lacks = maps.stream()
                .flatMap(map -> settings.persistenceGap().apply(map).stream())
                .findFirst()
                .orElse(null);
        return Codec.encode(out -> {
            out.writeUTF(running());
            Codec.writeString(out, lacks);
        });
    }

    public static DiskAnswer decode(byte[] answer) {
        return Codec.decodeExact(answer, in -> new DiskAnswer(in.readUTF(), Codec.readString(in)));
    }

    /// Why this member does not suit a batch run by `expected` versions, or null.
    public String gap(String expected) {
        return environment.equals(expected) ? lacks : "it runs " + environment + ", the batch " + expected;
    }
}
