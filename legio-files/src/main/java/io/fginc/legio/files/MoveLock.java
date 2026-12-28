package io.fginc.legio.files;

import io.fginc.legio.spi.BoundedInput;
import io.fginc.legio.spi.Clock;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.FileSystemException;
import java.time.Duration;
import java.util.Arrays;

/**
 * The lock of one tree's directory moves between two directories, an entry of the moves map with a
 * lease: holder and expiry. Holding it, a mover may check that the target is not below the moved
 * directory and know the check stays true until it commits; the sweep holds it while it walks the
 * tree. A holder that dies frees it when its lease runs out.
 */
final class MoveLock {

    /** Key of the lock in the moves map; move ids are random and never collide with it. */
    static final String KEY = "lock";

    /** How long the lock holds without being released. */
    static final Duration LEASE = Duration.ofSeconds(30);

    @FunctionalInterface
    interface Recovery {
        void settle(String holder) throws IOException;
    }

    private final Recovery recovery;
    private final TreeMaps maps;
    private final String map;
    private final Clock clock;
    private final Namespace.Pause pause;

    MoveLock(TreeMaps maps, String map, Clock clock, Namespace.Pause pause, Recovery recovery) {
        this.recovery = recovery;
        this.maps = maps;
        this.map = map;
        this.clock = clock;
        this.pause = pause;
    }

    /**
     * Takes the lock for {@code holder}, waiting while another holder's lease runs.
     *
     * @throws FileSystemException after waiting twice the lease
     */
    void take(String holder) throws IOException {
        long waited = 0;
        for (long wait = 1; ; wait = Math.min(wait * 2, 100)) {
            long now = clock.millis();
            byte[] mine = encode(holder, now + LEASE.toMillis());
            byte[] raw = maps.get(map, KEY);
            if (raw != null && expired(raw, now)) {
                dropExpired(raw);
                continue;
            }
            boolean taken = raw == null
                    ? maps.putIfAbsent(map, KEY, mine) || Arrays.equals(maps.get(map, KEY), mine)
                    : holder(raw).equals(holder) && maps.swap(map, KEY, raw, mine);
            if (taken) {
                return;
            }
            if (waited > 2 * LEASE.toMillis()) {
                throw new FileSystemException(null, null, "another directory move held the move lock for too long");
            }
            pause.pause(Duration.ofMillis(wait));
            waited += wait;
        }
    }

    /** Extends {@code holder}'s lease by {@link #LEASE}; false if it lost the lock (its lease ran out). */
    boolean renew(String holder) throws IOException {
        byte[] raw = maps.get(map, KEY);
        return raw != null
                && holder(raw).equals(holder)
                && maps.swap(map, KEY, raw, encode(holder, clock.millis() + LEASE.toMillis()));
    }

    /** Releases the lock if {@code holder} still holds it. */
    void release(String holder) throws IOException {
        byte[] raw = maps.get(map, KEY);
        if (raw != null && holder(raw).equals(holder)) {
            maps.swap(map, KEY, raw, null);
        }
    }

    /**
     * Settle the old holder before freeing its lease. A paused mover then cannot commit
     * after its successor checks for cycles, even if it resumes just before its commit CAS.
     * A sweep has no corresponding move record.
     */
    void dropExpired(byte[] raw) throws IOException {
        if (expired(raw, clock.millis())) {
            recovery.settle(holder(raw));
            maps.swap(map, KEY, raw, null);
        }
    }

    private static boolean expired(byte[] raw, long now) {
        try (DataInputStream in = new BoundedInput(raw)) {
            in.readUTF();
            return in.readLong() < now;
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    private static String holder(byte[] raw) {
        try (DataInputStream in = new BoundedInput(raw)) {
            return in.readUTF();
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    private static byte[] encode(String holder, long expiresAt) {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream(64);
        try (DataOutputStream out = new DataOutputStream(bytes)) {
            out.writeUTF(holder);
            out.writeLong(expiresAt);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        return bytes.toByteArray();
    }
}
