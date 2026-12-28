package io.fginc.legio.internal.net;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.compute.ComputeMessages.TaskRequest;
import io.fginc.legio.internal.partition.PartitionMessages.Copy;
import io.fginc.legio.internal.partition.PartitionMessages.Pull;
import io.fginc.legio.spi.BoundedInput;
import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.lang.management.ManagementFactory;
import org.junit.jupiter.api.Test;

class WireTest {

    /** Most bytes a refused message may make the reading thread allocate. */
    private static final long SMALL = 1024 * 1024;

    @Test
    void malformedMemberFieldsAreDecodingErrors() throws IOException {
        byte[] body = bytes(out -> {
            out.writeBoolean(true);
            out.writeUTF("pod");
            out.writeUTF("host\nother");
            out.writeInt(5701);
            out.writeBoolean(false);
        });
        assertThrows(IOException.class, () -> Wire.readMember(new BoundedInput(body)));
    }

    @Test
    void aByteArrayLongerThanItsMessageIsRefusedBeforeAllocation() throws IOException {
        byte[] body = bytes(out -> {
            out.writeInt(Integer.MAX_VALUE);
            out.writeInt(42);
        });
        long allocated =
                allocatedBy(() -> assertThrows(IOException.class, () -> Wire.readBytes(new BoundedInput(body))));
        assertTrue(allocated < SMALL, allocated + " bytes allocated for a 8-byte message");
    }

    @Test
    void negativeLengthsAreRefusedButNullStaysReadable() throws IOException {
        assertNull(Wire.readBytes(new BoundedInput(bytes(out -> out.writeInt(-1)))));
        assertThrows(IOException.class, () -> Wire.readBytes(new BoundedInput(bytes(out -> out.writeInt(-2)))));
        assertThrows(IOException.class, () -> BoundedInput.count(new BoundedInput(bytes(out -> out.writeInt(-5))), 1));
        byte[] value = {1, 2, 3};
        assertArrayEquals(value, Wire.readBytes(new BoundedInput(bytes(out -> Wire.writeBytes(out, value)))));
    }

    @Test
    void aCountIsBoundedByTheBytesLeftTimesTheSmallestItem() throws IOException {
        byte[] eight = bytes(out -> {
            out.writeInt(2);
            out.writeLong(0);
        });
        assertEquals(2, BoundedInput.count(new BoundedInput(eight), 4));
        assertThrows(IOException.class, () -> BoundedInput.count(new BoundedInput(eight), 8));
    }

    @Test
    void aPullWithoutThePrimaryFlagStillReadsAsAnOrdinaryCopy() throws IOException {
        byte[] leaves = {1, 2, 3};
        byte[] previous = bytes(out -> {
            out.writeInt(7);
            out.writeLong(9);
            out.writeLong(11);
            out.writeInt(0);
            Wire.writeBytes(out, leaves);
        });
        Pull old = Pull.TYPE.reader().read(new BoundedInput(previous));
        assertFalse(old.forPrimary());
        assertArrayEquals(leaves, old.leaves());

        byte[] current = bytes(new Pull(7, 9, 11, 0, leaves, true)::write);
        assertTrue(Pull.TYPE.reader().read(new BoundedInput(current)).forPrimary());
    }

    @Test
    void aCopyWithoutACompletePrimaryFlagCannotCertifyABackup() throws IOException {
        byte[] current =
                bytes(new Copy(0, 3, java.util.List.of(), java.util.Map.of(), java.util.List.of(), true, true)::write);
        assertTrue(Copy.TYPE.reader().read(new BoundedInput(current)).completePrimary());
        byte[] previous = java.util.Arrays.copyOf(current, current.length - 1);
        Copy old = Copy.TYPE.reader().read(new BoundedInput(previous));
        assertTrue(old.last());
        assertFalse(old.completePrimary());
    }

    @Test
    void messagesAnnouncingHugeListsAreRefusedBeforeAllocation() throws IOException {
        // A partition copy announcing 2^31 - 1 entries, and a task over as many partitions.
        byte[] copy = bytes(out -> {
            out.writeInt(0);
            out.writeLong(1);
            out.writeInt(Integer.MAX_VALUE);
        });
        byte[] task = bytes(out -> {
            out.writeLong(1);
            Wire.writeMember(out, null);
            out.writeByte(0);
            out.writeBoolean(false);
            Wire.writeBytes(out, null);
            out.writeInt(Integer.MAX_VALUE);
        });
        long allocated = allocatedBy(() -> {
            assertThrows(IOException.class, () -> Copy.TYPE.reader().read(new BoundedInput(copy)));
            assertThrows(IOException.class, () -> TaskRequest.TYPE.reader().read(new BoundedInput(task)));
        });
        assertTrue(allocated < SMALL, allocated + " bytes allocated for two short messages");
    }

    interface Body {
        void write(DataOutputStream out) throws IOException;
    }

    static byte[] bytes(Body body) throws IOException {
        ByteArrayOutputStream buffer = new ByteArrayOutputStream();
        DataOutputStream out = new DataOutputStream(buffer);
        body.write(out);
        out.flush();
        return buffer.toByteArray();
    }

    /** Bytes the current thread allocates while running {@code action}. */
    static long allocatedBy(Runnable action) {
        var threads = (com.sun.management.ThreadMXBean) ManagementFactory.getThreadMXBean();
        long before = threads.getCurrentThreadAllocatedBytes();
        try {
            action.run();
        } catch (OutOfMemoryError e) {
            return Long.MAX_VALUE;
        }
        return threads.getCurrentThreadAllocatedBytes() - before;
    }
}
