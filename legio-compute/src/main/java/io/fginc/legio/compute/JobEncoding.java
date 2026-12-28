package io.fginc.legio.compute;

import io.fginc.legio.*;
import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HexFormat;
import java.util.List;
import java.util.TreeSet;

final class JobEncoding {
    private JobEncoding() {}
    /** What is recorded: serialized steps, sorted members (the same bytes from any JVM), and their digest. */
    record Encoded(byte[] first, List<byte[]> next, List<String> readers, List<String> controllers, String digest) {}

    static Encoded encode(JobDefinition definition) {
        byte[] task = MemberContext.encodeTask(definition.first());
        List<byte[]> steps =
                definition.next().stream().map(MemberContext::encodeTask).toList();
        List<String> read = sorted(definition.readers());
        List<String> control = sorted(definition.controllers());
        return new Encoded(
                task, steps, read, control, digest(task, steps, read, control, definition.resultRetention()));
    }

    private static List<String> sorted(Collection<String> members) {
        return List.copyOf(new TreeSet<>(members));
    }

    /** SHA-256 of the parts, each group with its size and each part with its length: no two definitions share an input. */
    private static String digest(
            byte[] first, List<byte[]> next, List<String> readers, List<String> controllers, Duration resultRetention) {
        List<List<byte[]>> groups = new ArrayList<>();
        groups.add(List.of(first));
        groups.add(next);
        for (List<String> members : List.of(readers, controllers)) {
            groups.add(members.stream()
                    .map(m -> m.getBytes(StandardCharsets.UTF_8))
                    .toList());
        }
        ByteArrayOutputStream buffer = new ByteArrayOutputStream();
        try (DataOutputStream out = new DataOutputStream(buffer)) {
            out.writeLong(resultRetention.toMillis());
            for (List<byte[]> group : groups) {
                out.writeInt(group.size());
                for (byte[] part : group) {
                    out.writeInt(part.length);
                    out.write(part);
                }
            }
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(buffer.toByteArray()));
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("Every Java platform has SHA-256", e);
        }
    }
}
