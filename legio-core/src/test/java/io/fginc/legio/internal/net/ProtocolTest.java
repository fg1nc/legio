package io.fginc.legio.internal.net;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.net.Socket;
import java.time.Duration;
import org.junit.jupiter.api.Test;

class ProtocolTest {
    @Test
    void oldAndCurrentFramesAndRefusal() throws Exception {
        try (var server = new TcpTransport("127.0.0.1", 0, false, Duration.ofSeconds(3))) {
            server.start(bytes -> bytes);
            for (int offer : new int[] {0, 1, 2}) {
                try (var socket = new Socket("127.0.0.1", server.port())) {
                    socket.setSoTimeout(3000);
                    var out = new DataOutputStream(socket.getOutputStream());
                    var in = new DataInputStream(socket.getInputStream());
                    out.writeInt(0x4c47494f);
                    out.writeByte(offer);
                    out.writeByte(0);
                    out.write(new byte[32]);
                    assertEquals(0x4c47494f, in.readInt());
                    assertEquals(offer == 0 ? 2 : offer, in.readUnsignedByte());
                    assertEquals(offer == 0 ? 4 : 0, in.readUnsignedByte());
                    if (offer == 0) continue;
                    for (long id = 1; id <= 2; id++) {
                        int length = offer == 1 ? 10 : 11;
                        out.writeInt(length);
                        out.writeLong(id);
                        out.writeByte(0);
                        if (offer == 2) out.writeByte(2);
                        out.writeByte(42);
                        assertEquals(length, in.readInt());
                        assertEquals(id, in.readLong());
                        assertEquals(1, in.readByte());
                        if (offer == 2) assertEquals(2, in.readByte());
                        assertEquals(42, in.readByte());
                    }
                }
            }
        }
    }
}
