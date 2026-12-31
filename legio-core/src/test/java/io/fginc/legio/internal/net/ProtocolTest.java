package io.fginc.legio.internal.net;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.net.Socket;
import java.time.Duration;
import org.junit.jupiter.api.Test;

class ProtocolTest {

    private static final byte FRAMES_2 = 2;

    @Test
    void theSameClusterProtocolCarriesBothFrameFormats() throws Exception {
        try (var server = open()) {
            for (byte flags : new byte[] {0, FRAMES_2}) {
                try (var socket = hello(server, ClusterProtocol.NUMBER, flags)) {
                    var out = new DataOutputStream(socket.getOutputStream());
                    var in = new DataInputStream(socket.getInputStream());
                    boolean second = flags == FRAMES_2;
                    assertEquals(0x4c47494f, in.readInt());
                    assertEquals(second ? 2 : 1, in.readUnsignedByte());
                    assertEquals(0, in.readUnsignedByte());
                    for (long id = 1; id <= 2; id++) {
                        int length = second ? 11 : 10;
                        out.writeInt(length);
                        out.writeLong(id);
                        out.writeByte(0);
                        if (second) out.writeByte(2);
                        out.writeByte(42);
                        assertEquals(length, in.readInt());
                        assertEquals(id, in.readLong());
                        assertEquals(1, in.readByte());
                        if (second) assertEquals(2, in.readByte());
                        assertEquals(42, in.readByte());
                    }
                }
            }
        }
    }

    @Test
    void theTwoPreviousReleasesCannotAcknowledgeAReplicatedDestroy() {
        for (byte offer : new byte[] {1, 2, 3}) {
            org.junit.jupiter.api.Assertions.assertNotEquals(offer, ClusterProtocol.NUMBER);
            String version = offer == 3 ? "0.10.0" : "0.9.0";
            var message = ClusterProtocol.refusal("peer", offer).getMessage();
            org.junit.jupiter.api.Assertions.assertTrue(message.contains("peer runs Legio " + version), message);
        }
    }

    @Test
    void anyOtherClusterProtocolIsRefusedWithTheNumberOfThisOne() throws Exception {
        try (var server = open()) {
            for (int offer = 0; offer <= 255; offer++) {
                if (offer == ClusterProtocol.NUMBER) continue;
                try (var socket = hello(server, (byte) offer, FRAMES_2)) {
                    var in = new DataInputStream(socket.getInputStream());
                    assertEquals(0x4c47494f, in.readInt());
                    assertEquals(ClusterProtocol.NUMBER, in.readByte(), "to " + offer);
                    assertEquals(4, in.readByte(), "to " + offer);
                    assertEquals(-1, in.read(), "closed after the refusal of " + offer);
                }
            }
        }
    }

    private static TcpTransport open() throws IOException {
        var server = new TcpTransport("127.0.0.1", 0, false, Duration.ofSeconds(3));
        server.start(bytes -> bytes);
        return server;
    }

    private static Socket hello(TcpTransport server, byte protocol, byte flags) throws IOException {
        var socket = new Socket("127.0.0.1", server.port());
        socket.setSoTimeout(3000);
        var out = new DataOutputStream(socket.getOutputStream());
        out.writeInt(0x4c47494f);
        out.writeByte(protocol);
        out.writeByte(flags);
        out.write(new byte[32]);
        return socket;
    }
}
