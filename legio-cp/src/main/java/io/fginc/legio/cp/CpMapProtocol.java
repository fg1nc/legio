package io.fginc.legio.cp;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.UncheckedIOException;

/**
 * The bytes exchanged with {@link CpMapStateMachine}: commands, queries, answers and snapshots.
 *
 * <p>There is one command, {@link #TRANSACTION}: an id, whether it is sent again after a lost
 * answer, the versions read (each must still be the key's version), the values expected (each must
 * still be the key's value), the writes, and whether the answer carries values. Every write of the CP
 * maps is one, a single {@code put} included, so that the id makes every write idempotent. Its answer
 * starts with {@link #COMMITTED}, {@link #CONFLICT} or {@link #UNKNOWN}.
 *
 * <p>Byte arrays are written as their length then their bytes, {@code -1} standing for null (an
 * absent value, a removal).
 */
final class CpMapProtocol {

    // Command.
    /** id, resent, reads (map, key, version)*, expected (map, key, value or null)*, writes (map, key, value or null)*, previous. */
    static final byte TRANSACTION = 1;

    /** id, resent, map: removes the map; {@link #COMMITTED} then whether it held a key, or {@link #UNKNOWN}. */
    static final byte DESTROY = 2;

    // Queries.
    /** (map, key)* -> (value or null, version)*. */
    static final byte READ = 10;
    /** (map, key, version)* -> whether every version is still the key's. */
    static final byte VALIDATE = 11;
    /** map -> number of keys. */
    static final byte SIZE = 12;
    /** map -> its keys, in the order of their bytes. */
    static final byte KEYS = 13;

    /** map, whether to include that name -> whether names remain after these, then the names from there on, in order. */
    static final byte MAPS = 14;
    /** map -> number of keys, bytes of the keys and values. */
    static final byte MEASURES = 15;

    /** The most names one {@link #MAPS} answers, and the bytes after which it stops. */
    static final int MAPS_PAGE = 1_000;

    static final int MAPS_PAGE_BYTES = 256 * 1024;

    // Answer statuses of a transaction.
    /** Applied; the values the writes replaced follow when asked for, in the order of the writes. */
    static final byte COMMITTED = 0;
    /**
     * Not applied: a version read or a value expected is no longer the key's. When values are asked
     * for, those of the keys expected follow, in their order: {@code putIfAbsent} finds there the
     * value that is present.
     */
    static final byte CONFLICT = 1;
    /**
     * Not applied now: sent again, and its first answer may have been forgotten to keep the answers
     * within their bounds, so the first attempt may or may not have applied.
     */
    static final byte UNKNOWN = 2;

    /** Format of {@link CpMapStateMachine#snapshot()}. */
    static final int SNAPSHOT_FORMAT = 2;

    private CpMapProtocol() {}

    /** Writes a command, a query, an answer or a snapshot. */
    static final class Out {
        private final ByteArrayOutputStream bytes = new ByteArrayOutputStream(64);
        private final DataOutputStream out = new DataOutputStream(bytes);

        Out writeByte(int v) {
            try {
                out.writeByte(v);
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
            return this;
        }

        Out writeBoolean(boolean v) {
            return writeByte(v ? 1 : 0);
        }

        Out writeInt(int v) {
            try {
                out.writeInt(v);
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
            return this;
        }

        Out writeLong(long v) {
            try {
                out.writeLong(v);
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
            return this;
        }

        Out writeString(String v) {
            try {
                out.writeUTF(v);
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
            return this;
        }

        /** Writes {@code v}, or {@code -1} for null. */
        Out writeBytes(byte[] v) {
            if (v == null) {
                return writeInt(-1);
            }
            writeInt(v.length);
            try {
                out.write(v);
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
            return this;
        }

        byte[] toByteArray() {
            return bytes.toByteArray();
        }
    }

    /** Reads what {@link Out} wrote. */
    static final class In {
        private final DataInputStream in;

        In(byte[] bytes) {
            this.in = new DataInputStream(new ByteArrayInputStream(bytes));
        }

        byte readByte() {
            try {
                return in.readByte();
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
        }

        boolean readBoolean() {
            return readByte() != 0;
        }

        int readInt() {
            try {
                return in.readInt();
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
        }

        long readLong() {
            try {
                return in.readLong();
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
        }

        String readString() {
            try {
                return in.readUTF();
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
        }

        /** Reads a byte array, null for {@code -1}. */
        byte[] readBytes() {
            int length = readInt();
            if (length < 0) {
                return null;
            }
            byte[] v = new byte[within(length)];
            try {
                in.readFully(v);
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
            return v;
        }

        /**
         * Reads a count of elements that follow, each at least one byte: refuses a negative count or
         * one beyond the bytes left, before anything is sized by it.
         */
        int readCount() {
            int count = readInt();
            if (count < 0) {
                throw new IllegalArgumentException("Negative count " + count);
            }
            return within(count);
        }

        /** Refuses bytes left after the last field. */
        void end() {
            int left = available();
            if (left > 0) {
                throw new IllegalArgumentException(left + " bytes after the end");
            }
        }

        private int within(int length) {
            if (length > available()) {
                throw new IllegalArgumentException("Length " + length + " beyond the " + available() + " bytes left");
            }
            return length;
        }

        private int available() {
            try {
                return in.available();
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
        }
    }
}
