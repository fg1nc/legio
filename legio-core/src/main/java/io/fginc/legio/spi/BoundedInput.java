package io.fginc.legio.spi;

import java.io.ByteArrayInputStream;
import java.io.DataInput;
import java.io.DataInputStream;
import java.io.IOException;

/**
 * Reads a message, or any record, held whole in memory. It knows how many bytes are left, so
 * {@link #count} and {@link #checked} refuse a length larger than what follows before anything is
 * allocated: a few bytes from a peer can never make a node allocate gigabytes.
 *
 * <p>Use it for every body that came from another member or a client, and for records stored in
 * maps (other members write them too). Size every array or collection by a length read through
 * {@link #count} or {@link #checked}.
 */
public final class BoundedInput extends DataInputStream {

    private final ByteArrayInputStream bytes;

    public BoundedInput(byte[] body) {
        this(new ByteArrayInputStream(body));
    }

    public BoundedInput(byte[] body, int offset, int length) {
        this(new ByteArrayInputStream(body, offset, length));
    }

    private BoundedInput(ByteArrayInputStream bytes) {
        super(bytes);
        this.bytes = bytes;
    }

    /** Bytes not read yet; exact. */
    public int remaining() {
        return bytes.available();
    }

    /**
     * Reads the count of the items that follow, each taking at least {@code minBytes} encoded.
     * Refuses a negative count and, on a {@link BoundedInput}, a count whose items could not fit in
     * the bytes left.
     */
    public static int count(DataInput in, int minBytes) throws IOException {
        return checked(in, in.readInt(), minBytes);
    }

    /** {@code n} if {@code n} items of at least {@code minBytes} each can follow, else an IOException. */
    public static int checked(DataInput in, int n, int minBytes) throws IOException {
        if (n < 0) {
            throw new IOException("Malformed message: negative length " + n);
        }
        if (in instanceof BoundedInput body && (long) n * minBytes > body.remaining()) {
            throw new IOException("Malformed message: " + n + " items announced, " + body.remaining() + " bytes left");
        }
        return n;
    }
}
