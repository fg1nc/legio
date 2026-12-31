package io.fginc.legio.batch;

import io.fginc.legio.LegioMap;
import io.fginc.legio.MemberContext;
import io.fginc.legio.ServiceMaps;
import io.fginc.legio.api.LegioException;
import io.fginc.legio.api.UnknownOutcomeException;
import io.fginc.legio.engine.Codec;
import java.io.ByteArrayOutputStream;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.Arrays;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.Callable;
import java.util.regex.Pattern;
import java.util.stream.IntStream;

/// Immutable objects of one map, each named by its SHA-256 and split in chunks. Writing the same bytes
/// twice, even from two members at once, gives one object.
///
/// The chunks belong to the write that made them: an object being deleted and written again at the same
/// time never mixes the two.
///
/// @param local member, for its clock and its identifiers
/// @param map the map itself, with the consistency its copies need
record Blobs(MemberContext local, LegioMap<String, byte[]> map) {
    private static final System.Logger LOG = System.getLogger(Blobs.class.getName());
    private static final int CHUNK = 256 * 1024;
    private static final int PAUSE_MILLIS = 100;
    private static final int PAUSES_PER_WARNING = 600;
    /// A backup or a member that restarts takes a few seconds, and is nobody's concern.
    private static final int QUIET_PAUSES = 100;
    private static final Pattern OBJECT = Pattern.compile("([a-z]+/[0-9a-f]{64})(?:/(\\d+)-[^/]+/\\d+)?");

    /// @param write names the chunks: the time of the write that made them, then a unique identifier
    /// @param used when someone last asked to keep the object
    private record Header(int length, String write, long used) {
        byte[] encode() {
            return Codec.encode(out -> {
                out.writeInt(length);
                out.writeUTF(write);
                out.writeLong(used);
            });
        }

        /// {@return the header, or null if it is absent or altered}
        static Header decode(byte[] bytes) {
            if (bytes == null) return null;
            try {
                var header = Codec.decodeExact(bytes, in -> new Header(in.readInt(), in.readUTF(), in.readLong()));
                return header.length < 0 ? null : header;
            } catch (RuntimeException altered) {
                return null;
            }
        }

        /// Never the same bytes, even in the same millisecond: a deletion that read this one leaves the object.
        Header touched(long now) {
            return new Header(length, write, Math.max(now, used + 1));
        }

        List<String> chunks(String key) {
            return IntStream.range(0, Math.ceilDiv(length, CHUNK))
                    .mapToObj(i -> key + "/" + write + "/" + i)
                    .toList();
        }
    }

    static MessageDigest sha256() {
        try {
            return MessageDigest.getInstance("SHA-256");
        } catch (NoSuchAlgorithmException impossible) {
            throw new AssertionError(impossible);
        }
    }

    static String digest(byte[] bytes) {
        return HexFormat.of().formatHex(sha256().digest(bytes));
    }

    private MissingArtifactException missing(String key) {
        return new MissingArtifactException(key.replace('/', ' '), "is missing from map '" + map.name() + "'");
    }

    /// Returns once enough copies confirmed every byte. The header comes last. An object already there is
    /// written again: reading it would not prove that each copy holds it.
    String put(String kind, byte[] bytes) {
        String digest = digest(bytes);
        String key = kind + "/" + digest;
        while (true) {
            byte[] known = map.get(key);
            var former = Header.decode(known);
            boolean same = former != null && former.length == bytes.length;
            long now = local.clock().millis();
            var header = same ? former.touched(now) : new Header(bytes.length, now + "-" + local.newId(), now);
            var chunks = header.chunks(key);
            for (int i = 0; i < chunks.size(); i++) {
                map.set(chunks.get(i), Arrays.copyOfRange(bytes, i * CHUNK, Math.min(bytes.length, (i + 1) * CHUNK)));
            }
            boolean named = known == null
                    ? map.putIfAbsent(key, header.encode()) == null
                    : map.replace(key, known, header.encode());
            if (named) break;
            if (!same) chunks.forEach(map::delete);
        }
        get(kind, digest);
        return digest;
    }

    /// Reads and checks an object.
    /// @throws MissingArtifactException if it is absent, incomplete or altered
    byte[] get(String kind, String digest) {
        String key = kind + "/" + digest;
        var header = Header.decode(map.get(key));
        if (header == null) throw missing(key);
        var parts = new ByteArrayOutputStream();
        for (String chunk : header.chunks(key)) {
            byte[] part = map.get(chunk);
            if (part == null) throw missing(key);
            parts.writeBytes(part);
        }
        byte[] bytes = parts.toByteArray();
        if (!digest(bytes).equals(digest)) {
            throw new MissingArtifactException(kind + " " + digest, "was altered");
        }
        return bytes;
    }

    /// Protects an object from the next cleaning.
    /// @throws MissingArtifactException if it is absent
    void touch(String kind, String digest) {
        String key = kind + "/" + digest;
        while (true) {
            byte[] known = map.get(key);
            var header = Header.decode(known);
            if (header == null) throw missing(key);
            if (map.replace(key, known, header.touched(local.clock().millis()).encode())) return;
        }
    }

    /// {@return headers of the objects nobody asked to keep since `limit`, by `kind/digest`}
    Map<String, byte[]> unused(long limit) {
        var unused = new TreeMap<String, byte[]>();
        for (String key : List.copyOf(map.keySet())) {
            var name = OBJECT.matcher(key);
            if (!name.matches() || name.group(2) != null) continue;
            byte[] bytes = map.get(key);
            var header = Header.decode(bytes);
            if (header != null && header.used < limit) unused.put(key, bytes);
        }
        return unused;
    }

    /// Deletes an object, unless it was used since its header was read.
    boolean delete(String key, byte[] header) {
        if (!map.remove(key, header)) return false;
        var known = Header.decode(header);
        if (known != null) known.chunks(key).forEach(map::delete);
        return true;
    }

    /// Deletes the chunks written before `limit` that no header names: their write or their deletion was
    /// interrupted.
    void sweep(long limit) {
        for (String key : List.copyOf(map.keySet())) {
            var name = OBJECT.matcher(key);
            if (!name.matches() || name.group(2) == null || Long.parseLong(name.group(2)) >= limit) continue;
            var header = Header.decode(map.get(name.group(1)));
            if (header == null || !key.startsWith(name.group(1) + "/" + header.write + "/")) map.delete(key);
        }
    }

    /// Deletes everything but these objects. Only for a map where no writer still needs its own.
    /// @param digests objects to keep, whatever their kind
    void retain(Set<String> digests) {
        var kept = new HashSet<String>();
        var keys = List.copyOf(map.keySet());
        for (String key : keys) {
            var name = OBJECT.matcher(key);
            if (!name.matches() || name.group(2) != null || !digests.contains(key.substring(key.indexOf('/') + 1)))
                continue;
            kept.add(key);
            var header = Header.decode(map.get(key));
            if (header != null) kept.addAll(header.chunks(key));
        }
        for (String key : keys) if (!kept.contains(key)) map.delete(key);
    }

    interface Step<T> {
        T run() throws InterruptedException;
    }

    /// Repeats an operation that may run twice until enough copies answer, however long they stay away.
    /// After ten seconds, a warning says each minute what is missing. Interrupt the caller to give up.
    static <T> T confirmed(Step<T> operation) throws InterruptedException {
        try {
            return confirmedCall(operation::run);
        } catch (InterruptedException | RuntimeException failure) {
            throw failure;
        } catch (Exception impossible) {
            throw new AssertionError(impossible);
        }
    }

    /// As [#confirmed(Step)], for an operation that throws anything.
    static <T> T confirmedCall(Callable<T> operation) throws Exception {
        for (int attempt = 0; ; attempt++) {
            Batch.checkInterrupted();
            try {
                return operation.call();
            } catch (LegioException failure) {
                if (!passing(failure)) throw failure;
                if (attempt % PAUSES_PER_WARNING == QUIET_PAUSES) {
                    LOG.log(System.Logger.Level.WARNING, "Batch waits for its copies: " + failure.getMessage());
                }
            }
            Thread.sleep(PAUSE_MILLIS);
        }
    }

    /// As [#confirmed(Step)], but for a caller that waits for the answer: gives up with the last failure
    /// after ten seconds.
    static <T> T soonConfirmed(Step<T> operation) throws InterruptedException {
        for (int attempt = 0; ; attempt++) {
            Batch.checkInterrupted();
            try {
                return operation.run();
            } catch (LegioException failure) {
                if (!passing(failure) || attempt >= QUIET_PAUSES) throw failure;
            }
            Thread.sleep(PAUSE_MILLIS);
        }
    }

    /// The job can interrupt its coordinator even halfway through erasing late writes. Finish the
    /// idempotent cleanup within the same retry budget as soonConfirmed, then restore cancellation.
    static void finishCleanup(Runnable cleanup) {
        boolean interrupted = Thread.interrupted();
        try {
            for (int attempt = 0; ; attempt++) {
                try {
                    cleanup.run();
                    return;
                } catch (LegioException failure) {
                    boolean cancelled = Thread.interrupted();
                    interrupted |= cancelled;
                    if (attempt >= QUIET_PAUSES || (!cancelled && !passing(failure))) throw failure;
                }
                try {
                    Thread.sleep(PAUSE_MILLIS);
                } catch (InterruptedException stopped) {
                    interrupted = true;
                }
            }
        } finally {
            if (interrupted) Thread.currentThread().interrupt();
        }
    }

    static void confirmed(Runnable operation) throws InterruptedException {
        confirmed(() -> {
            operation.run();
            return null;
        });
    }

    private static boolean passing(LegioException failure) {
        if (failure instanceof UnknownOutcomeException) return true;
        return switch (ServiceMaps.classify(failure)) {
            case PARTIAL, RETRYABLE, SUPERSEDED -> true;
            case REFUSED, OTHER -> false;
        };
    }
}
