package io.fginc.legio.benchmark;

import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.nio.ByteOrder;

/** The counter held in the first eight bytes of a value. */
final class Counter {
    private static final VarHandle LONG = MethodHandles.byteArrayViewVarHandle(long[].class, ByteOrder.BIG_ENDIAN);

    private Counter() {}

    static long read(byte[] value) {
        return (long) LONG.get(value, 0);
    }

    static byte[] with(byte[] value, long counter) {
        byte[] copy = value.clone();
        LONG.set(copy, 0, counter);
        return copy;
    }
}
