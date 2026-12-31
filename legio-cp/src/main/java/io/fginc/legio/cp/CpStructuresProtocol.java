package io.fginc.legio.cp;

import io.fginc.legio.api.LegioReference;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.UncheckedIOException;

/**
 * The bytes exchanged with {@link CpStructuresStateMachine}: commands, queries and answers. Each
 * command starts with its type; the commands of a session then carry the session, its secret, a
 * sequence number unique within the session and the session's acknowledged floor (every sequence
 * below it has been answered or given up), which the state machine uses to apply a retried command
 * once. The secret, drawn at random by the member that opens the session, keeps the other members
 * from acting in its name: a command with another secret is refused.
 */
final class CpStructuresProtocol {

    // Opening a session: TTL, how long the answers stay after it ends, secret.
    static final byte OPEN_SESSION = 1;
    // Renewing and closing a session: session, secret.
    static final byte HEARTBEAT = 2;
    static final byte CLOSE_SESSION = 3;

    // Commands of a session: session, secret, sequence, floor, then their own fields.
    /** name, thread, whether to wait in the queue rather than answer {@link #WAIT}. */
    static final byte LOCK = 10;

    static final byte UNLOCK = 11;
    /**
     * Gives up an earlier {@link #LOCK}, {@link #SEMAPHORE_ACQUIRE} or {@link #SEMAPHORE_DRAIN} of the
     * session whose answer the client will not use: target sequence, target type, then the target's own
     * fields. Undoes what the target took if it was applied, and makes it refused if it comes later;
     * answers whether it undid a grant.
     */
    static final byte CANCEL = 12;

    static final byte SEMAPHORE_INIT = 20;
    /** name, permits, whether to wait in the queue rather than answer {@link #WAIT}. */
    static final byte SEMAPHORE_ACQUIRE = 21;

    static final byte SEMAPHORE_RELEASE = 22;
    /** name; takes every free permit, answers how many (int). None while a waiter has its turn first. */
    static final byte SEMAPHORE_DRAIN = 23;
    /** name, permits to add, 0 or more; refused if the total would exceed {@link Integer#MAX_VALUE}. */
    static final byte SEMAPHORE_INCREASE = 24;
    /** name, permits to remove, 0 or more; refused if the total would fall below 0. */
    static final byte SEMAPHORE_REDUCE = 25;

    /** name, value; answers the value replaced. */
    static final byte LONG_SET = 30;
    /** name, delta; answers the new value. */
    static final byte LONG_ADD = 31;
    /** name, expected, update; answers whether the value was the one expected. */
    static final byte LONG_CAS = 32;

    /** The longest value of a reference, in bytes; a command with a longer one is refused. */
    static final int REFERENCE_MAX = LegioReference.MAX_BYTES;
    /** name, nullable value, whether to answer the value replaced rather than nothing. */
    static final byte REFERENCE_SET = 40;
    /** name, nullable expected, nullable update; answers whether the value was the one expected. */
    static final byte REFERENCE_CAS = 41;

    /** name, count (int, at least 1); opens a round if none is open, answers whether it did. */
    static final byte LATCH_SET = 42;
    /** name, round; takes 1 from the count if this round is still open, changes nothing otherwise. */
    static final byte LATCH_COUNT_DOWN = 43;

    /**
     * name, {@link Kind} code; removes the object, answers whether it existed. {@link #REFUSED} while a session
     * holds it or waits for it, and for a latch above 0.
     */
    static final byte DESTROY = 48;

    // Queries.
    /** name; answers whether it is held, then its fencing token, its session and its holds (int). */
    static final byte QUERY_LOCK = 50;

    static final byte QUERY_SEMAPHORE = 51;
    static final byte QUERY_LONG = 52;
    /** Answers a nullable value. */
    static final byte QUERY_REFERENCE = 53;
    /** name; answers the open round and its count (int), 0 and 0 when none is open. */
    static final byte QUERY_LATCH = 54;

    /**
     * name, {@link Kind} code, whether to include that name; answers whether names remain after these, their
     * number (int) and the names from there on, in order.
     */
    static final byte QUERY_OBJECTS = 58;
    /** name, {@link Kind} code; answers a number of measures (int), each a name and a long. */
    static final byte QUERY_MEASURES = 59;

    /** The most names one {@link #QUERY_OBJECTS} answers, and the bytes after which it stops. */
    static final int OBJECTS_PAGE = 1_000;

    static final int OBJECTS_PAGE_BYTES = 256 * 1024;

    /** The objects of this group. The code is in the log: it never changes. */
    enum Kind {
        LOCK(1),
        SEMAPHORE(2),
        ATOMIC_LONG(3),
        ATOMIC_REFERENCE(4),
        COUNT_DOWN_LATCH(5);

        final byte code;

        Kind(int code) {
            this.code = (byte) code;
        }

        static Kind of(byte code) {
            for (Kind kind : values()) if (kind.code == code) return kind;
            throw new IllegalArgumentException("Unknown kind of CP object " + code);
        }
    }

    // Watches (ConsensusGroup#watch).
    /** session, sequence: the answer of a command that waits in a queue, once it no longer does. */
    static final byte WATCH_GRANT = 60;
    /** name, round: {@link #OK} once this round is over, even if the next one is open already. */
    static final byte WATCH_LATCH = 61;

    // Answer statuses.
    /** Done; the payload depends on the command. */
    static final byte OK = 0;
    /** Not now (lock held by another owner, too few permits), and the command asked not to wait. */
    static final byte WAIT = 1;
    /** The session is closed or expired; nothing was applied. */
    static final byte EXPIRED = 2;
    /** A sequence the client already gave up on (below its floor); nothing was applied. */
    static final byte STALE = 3;
    /**
     * Refused by the state (not the owner of the lock, fewer permits held than released, a total of
     * permits out of bounds, permits changed before the init, a latch set to less than 1), or a command whose secret is not its
     * session's.
     */
    static final byte REFUSED = 4;
    /**
     * Not now: the command waits in the queue of the lock or semaphore, and its answer becomes the
     * grant once it is its turn.
     */
    static final byte QUEUED = 5;

    private CpStructuresProtocol() {}

    /** Writes a command, a query or an answer. */
    static final class Out {
        private final ByteArrayOutputStream bytes = new ByteArrayOutputStream(32);
        private final DataOutputStream out = new DataOutputStream(bytes);

        Out(byte type) {
            writeByte(type);
        }

        Out writeByte(int v) {
            try {
                out.writeByte(v);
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

        Out writeInt(int v) {
            try {
                out.writeInt(v);
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
            return this;
        }

        Out writeBoolean(boolean v) {
            return writeByte(v ? 1 : 0);
        }

        Out writeString(String v) {
            try {
                out.writeUTF(v);
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
            return this;
        }

        Out writeBytes(byte[] v) {
            writeInt(v.length);
            try {
                out.write(v);
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
            return this;
        }

        /** Bytes, or their absence. */
        Out writeNullable(byte[] v) {
            writeBoolean(v != null);
            return v == null ? this : writeBytes(v);
        }

        byte[] toBytes() {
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

        long readLong() {
            try {
                return in.readLong();
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
        }

        int readInt() {
            try {
                return in.readInt();
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
        }

        boolean readBoolean() {
            return readByte() != 0;
        }

        String readString() {
            try {
                return in.readUTF();
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
        }

        byte[] readBytes() {
            int length = readInt();
            if (length < 0) {
                throw new IllegalArgumentException("Negative length " + length);
            }
            byte[] v = new byte[within(length)];
            try {
                in.readFully(v);
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
            return v;
        }

        /** Bytes, or null for their absence. */
        byte[] readNullable() {
            return readBoolean() ? readBytes() : null;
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

    /** An answer with a status and nothing else. */
    static byte[] status(byte status) {
        return new byte[] {status};
    }

    /** The {@link #OK} answer of a {@link #SEMAPHORE_DRAIN} that took {@code permits}. */
    static byte[] drained(int permits) {
        return new Out(OK).writeInt(permits).toBytes();
    }

    /** The permits taken by the {@link #SEMAPHORE_DRAIN} answered {@code answer}, 0 if it took none. */
    static int drained(byte[] answer) {
        In in = new In(answer);
        return in.readByte() == OK && in.available() == Integer.BYTES ? in.readInt() : 0;
    }

    /** An {@link #OK} answer carrying {@code value}. */
    static byte[] ok(long value) {
        return new Out(OK).writeLong(value).toBytes();
    }

    /** An {@link #OK} answer carrying {@code value} or its absence. */
    static byte[] okNullable(byte[] value) {
        return new Out(OK).writeNullable(value).toBytes();
    }

    /** An {@link #OK} answer carrying {@code value}. */
    static byte[] ok(boolean value) {
        return new Out(OK).writeBoolean(value).toBytes();
    }

    /**
     * {@code name}, if it fits in a command. Check a name when its object is created: the commands are
     * written later, on a thread that has no caller to tell.
     *
     * @throws IllegalArgumentException if the name takes more than 65,535 bytes
     */
    static String checkedName(String name) {
        try {
            new Out(OK).writeString(name);
        } catch (UncheckedIOException tooLong) {
            throw new IllegalArgumentException("A CP name takes at most 65535 bytes", tooLong);
        }
        return name;
    }

    /** The header of a command of {@code session}. */
    static Out sessionCommand(byte type, long session, long secret, long sequence, long floor) {
        return new Out(type)
                .writeLong(session)
                .writeLong(secret)
                .writeLong(sequence)
                .writeLong(floor);
    }
}
