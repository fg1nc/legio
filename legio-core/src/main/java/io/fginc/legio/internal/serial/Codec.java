package io.fginc.legio.internal.serial;

/** Body of one type, after its type id: what a registered type writes and reads. */
interface Codec {

    void write(Object value, ByteWriter out);

    Object read(ByteReader in);
}
