package io.fginc.legio.internal.net;

import io.fginc.legio.internal.net.HandshakeException.Reason;
import io.fginc.legio.spi.Address;
import io.fginc.legio.spi.TransportSecurity;
import java.io.ByteArrayInputStream;
import java.io.DataInputStream;
import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;
import java.net.Socket;
import java.net.SocketTimeoutException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.SecureRandom;
import java.time.Duration;
import java.util.concurrent.TimeUnit;
import javax.net.ssl.SSLException;
import javax.net.ssl.SSLParameters;
import javax.net.ssl.SSLSocket;

/**
 * What a TCP connection between two nodes goes through before it carries frames.
 *
 * <ol>
 *   <li>With TLS: a TLS 1.3 handshake in which both ends present a certificate the other trusts.
 *       The accepting side looks at the first byte: a plaintext Legio hello is answered with a
 *       plaintext refusal ("TLS required"), so the other node can say why; a TLS record reaching a
 *       node without TLS is refused and logged there.</li>
 *   <li>The Legio hello, in plaintext or inside TLS:
 *       <pre>
 * dialer   → int magic "LGIO" | byte cluster protocol | byte flags (1 = has a cluster secret, 2 = frames v2) | 32-byte nonce
 * accepter → int magic | byte version | byte status [| 32-byte nonce | 32-byte proof]   (proof: with a secret)
 * dialer   → 32-byte proof                                                               (with a secret)
 * accepter → byte status                                                                 (with a secret)</pre>
 *       The version answered is the frame format of the connection. To a dialer of another
 *       {@link ClusterProtocol}, it is this node's protocol, with the status that refuses it; nothing
 *       else is ever sent to that dialer.
 *       A proof is the HMAC-SHA256, under the cluster secret, of a side label and both nonces: each
 *       side shows it holds the secret without sending it, and a proof cannot be replayed on another
 *       connection or reflected back to its sender. A node whose secret differs, or that has a
 *       secret when the other has none (or the reverse), is refused.</li>
 * </ol>
 *
 * Every read of the handshake is bounded by the timeout, so a peer that connects and stays silent
 * ties up nothing for long; {@link Acceptor} bounds the whole of an accepted one. Reads are
 * unbuffered: no byte of the first frame is consumed here.
 */
final class PeerHandshake {

    /** "LGIO": the first four bytes on every connection, after TLS when it is on. */
    static final int MAGIC = 0x4C47494F;

    /** The newest frame format, offered by a flag; {@link #LEGACY} without it. */
    static final byte VERSION = 2;

    private static final byte LEGACY = 1;
    private static final byte FLAG_V2 = 2;
    private final byte maximum;

    /**
     * A connection ready for frames: read and write {@code socket}, then {@link #close()} it.
     *
     * @param raw the TCP socket under {@code socket}; the same socket without TLS
     */
    record Session(Socket socket, Socket raw, byte version) {

        /** Closes the connection: the TLS socket, then the TCP socket under it. */
        void close() throws IOException {
            try {
                socket.close();
            } finally {
                raw.close();
            }
        }
    }

    private static final int TLS_HANDSHAKE_RECORD = 0x16;
    private static final String[] TLS_PROTOCOLS = {"TLSv1.3"};
    private static final int NONCE = 32;
    private static final byte FLAG_SECRET = 1;
    private static final byte OK = 0;
    private static final byte TLS_REQUIRED = 1;
    private static final byte SECRET_REQUIRED = 2;
    private static final byte NO_SECRET_HERE = 3;
    private static final byte WRONG_VERSION = 4;
    private static final byte WRONG_SECRET = 5;
    private static final byte[] DIALER = "legio dialer".getBytes(StandardCharsets.US_ASCII);
    private static final byte[] ACCEPTER = "legio accepter".getBytes(StandardCharsets.US_ASCII);

    private final TransportSecurity security;
    private final int timeoutMillis;
    private final SecureRandom random = new SecureRandom();

    PeerHandshake(TransportSecurity security, Duration timeout, byte maximum) {
        this.maximum = maximum;
        this.security = security;
        this.timeoutMillis = (int) Math.max(1, Math.min(Integer.MAX_VALUE, timeout.toMillis()));
    }

    /**
     * Secures a connection this node opened to {@code peer}.
     *
     * @return the socket to carry frames: {@code raw}, or the TLS socket over it
     * @throws HandshakeException when the peer is refused, or refuses this node
     */
    Session dial(Socket raw, Address peer) throws IOException {
        raw.setSoTimeout(timeoutMillis);
        Socket socket = raw;
        if (security.encrypted()) {
            SSLSocket tls =
                    (SSLSocket) security.tls().getSocketFactory().createSocket(raw, peer.host(), peer.port(), true);
            tls.setUseClientMode(true);
            SSLParameters parameters = tls.getSSLParameters();
            parameters.setProtocols(TLS_PROTOCOLS);
            if (security.verifyHostname()) {
                parameters.setEndpointIdentificationAlgorithm("HTTPS");
            }
            tls.setSSLParameters(parameters);
            try {
                tls.startHandshake();
            } catch (IOException e) {
                throw new HandshakeException(
                        Reason.TLS_FAILED,
                        "TLS handshake with " + peer + " failed (" + e.getMessage()
                                + "): its certificate is not trusted here or does not name it, it refused this"
                                + " node's certificate, or it has TLS off",
                        e);
            }
            socket = tls;
        }
        byte selected;
        try {
            selected = hello(socket, peer);
        } catch (SSLException e) {
            // TLS 1.3: the peer checks this node's certificate after the client side has finished.
            throw new HandshakeException(
                    Reason.TLS_FAILED,
                    "TLS handshake with " + peer + " failed (" + e.getMessage()
                            + "): it refused this node's certificate (not signed by an authority it trusts?)",
                    e);
        }
        raw.setSoTimeout(0);
        return new Session(socket, raw, selected);
    }

    /** The Legio hello and the secret proofs, as the dialer. */
    private byte hello(Socket socket, Address peer) throws IOException {
        byte version;
        DataInputStream in = new DataInputStream(socket.getInputStream());
        byte[] dialerNonce = nonce();
        socket.getOutputStream()
                .write(ByteBuffer.allocate(6 + NONCE)
                        .putInt(MAGIC)
                        .put(ClusterProtocol.NUMBER)
                        .put((byte) ((security.authenticated() ? FLAG_SECRET : 0) | (maximum == VERSION ? FLAG_V2 : 0)))
                        .put(dialerNonce)
                        .array());
        byte status;
        try {
            if (in.readInt() != MAGIC) {
                throw new HandshakeException(Reason.NOT_LEGIO, peer + " is not a Legio node");
            }
            version = in.readByte();
            status = in.readByte();
            if (status == WRONG_VERSION) {
                throw ClusterProtocol.refusal(peer.toString(), version);
            }
            if (status == OK && (version < LEGACY || version > maximum)) {
                throw new HandshakeException(
                        Reason.NOT_LEGIO, peer + " chose frame format " + version + ", at most " + maximum + " here");
            }
        } catch (EOFException e) {
            throw new HandshakeException(
                    Reason.NOT_LEGIO, peer + " closed the connection during the handshake: is it a Legio node?", e);
        }
        switch (status) {
            case OK -> {}
            case TLS_REQUIRED ->
                throw new HandshakeException(
                        Reason.TLS_REQUIRED,
                        peer
                                + " requires TLS and this node has TLS off: give it a certificate (LEGIO_TLS_KEYSTORE or LEGIO_TLS_CERTIFICATE)");
            case SECRET_REQUIRED ->
                throw new HandshakeException(
                        Reason.SECRET_MISSING,
                        peer + " requires a cluster secret and this node has none: set LEGIO_CLUSTER_SECRET");
            case NO_SECRET_HERE ->
                throw new HandshakeException(
                        Reason.SECRET_UNEXPECTED,
                        peer + " has no cluster secret and this node has one: set the same LEGIO_CLUSTER_SECRET"
                                + " on every node");
            default -> throw new HandshakeException(Reason.NOT_LEGIO, peer + " answered an unknown status " + status);
        }
        if (security.authenticated()) {
            byte[] accepterNonce = readFully(in, NONCE);
            byte[] accepterProof = readFully(in, Hmac.LENGTH);
            if (!Hmac.verify(security.clusterSecret(), accepterProof, ACCEPTER, dialerNonce, accepterNonce)) {
                throw new HandshakeException(
                        Reason.SECRET_WRONG, peer + " does not hold this cluster's secret: refused");
            }
            socket.getOutputStream().write(Hmac.sign(security.clusterSecret(), DIALER, dialerNonce, accepterNonce));
            byte verdict = readByte(in, peer.toString());
            if (verdict != OK) {
                throw new HandshakeException(
                        Reason.SECRET_WRONG, peer + " refused this node's cluster secret: the secrets differ");
            }
        }
        return version;
    }

    /**
     * Secures a connection another node opened to this one.
     *
     * @return the socket to carry frames: {@code raw}, or the TLS socket over it
     * @throws HandshakeException when the peer is refused
     */
    Session accept(Socket raw) throws IOException {
        raw.setSoTimeout(timeoutMillis);
        String peer = raw.getInetAddress().getHostAddress();
        DataInputStream rawIn = new DataInputStream(raw.getInputStream());
        int first = rawIn.read();
        if (first < 0) {
            throw new EOFException(peer + " closed the connection before the handshake");
        }
        Socket socket = raw;
        DataInputStream in;
        int magic;
        if (first == TLS_HANDSHAKE_RECORD) {
            if (!security.encrypted()) {
                throw new HandshakeException(
                        Reason.TLS_UNEXPECTED,
                        peer + " speaks TLS and this node has TLS off: refused. Give every node the same TLS"
                                + " settings (LEGIO_TLS_KEYSTORE)");
            }
            // Not closing raw with the TLS socket: a failed handshake would close it at once (see awaitClose).
            SSLSocket tls = (SSLSocket) security.tls()
                    .getSocketFactory()
                    .createSocket(raw, new ByteArrayInputStream(new byte[] {(byte) first}), false);
            tls.setUseClientMode(false);
            SSLParameters parameters = tls.getSSLParameters();
            parameters.setProtocols(TLS_PROTOCOLS);
            parameters.setNeedClientAuth(true);
            tls.setSSLParameters(parameters);
            try {
                tls.startHandshake();
            } catch (IOException e) {
                awaitClose(raw);
                throw new HandshakeException(
                        Reason.TLS_FAILED,
                        "TLS handshake with " + peer + " failed (" + e.getMessage()
                                + "): its certificate is missing or not trusted here, or it does not trust this"
                                + " node's",
                        e);
            }
            socket = tls;
            in = new DataInputStream(tls.getInputStream());
            magic = in.readInt();
        } else {
            in = rawIn;
            magic = (first << 24) | (in.readUnsignedByte() << 16) | (in.readUnsignedShort());
        }
        if (magic != MAGIC) {
            throw new HandshakeException(Reason.NOT_LEGIO, peer + " is not a Legio node: refused");
        }
        byte protocol = in.readByte();
        byte flags = in.readByte();
        boolean peerHasSecret = (flags & FLAG_SECRET) != 0;
        byte selected = maximum == VERSION && (flags & FLAG_V2) != 0 ? VERSION : LEGACY;
        byte[] dialerNonce = readFully(in, NONCE);
        if (protocol != ClusterProtocol.NUMBER) {
            refuse(socket, WRONG_VERSION);
            throw ClusterProtocol.refusal(peer, protocol);
        }
        if (security.encrypted() && socket == raw) {
            refuse(socket, TLS_REQUIRED);
            throw new HandshakeException(
                    Reason.TLS_REQUIRED, peer + " connected in plaintext and this node requires TLS: refused");
        }
        if (security.authenticated() != peerHasSecret) {
            refuse(socket, peerHasSecret ? NO_SECRET_HERE : SECRET_REQUIRED);
            throw peerHasSecret
                    ? new HandshakeException(
                            Reason.SECRET_UNEXPECTED,
                            peer + " has a cluster secret and this node has none: refused. Set the same"
                                    + " LEGIO_CLUSTER_SECRET on every node")
                    : new HandshakeException(
                            Reason.SECRET_MISSING, peer + " has no cluster secret: refused (LEGIO_CLUSTER_SECRET)");
        }
        if (!security.authenticated()) {
            socket.getOutputStream().write(header(selected, OK, 0).array());
            raw.setSoTimeout(0);
            return new Session(socket, raw, selected);
        }
        byte[] accepterNonce = nonce();
        socket.getOutputStream()
                .write(header(selected, OK, NONCE + Hmac.LENGTH)
                        .put(accepterNonce)
                        .put(Hmac.sign(security.clusterSecret(), ACCEPTER, dialerNonce, accepterNonce))
                        .array());
        byte[] dialerProof;
        try {
            dialerProof = readFully(in, Hmac.LENGTH);
        } catch (EOFException e) {
            throw new HandshakeException(
                    Reason.SECRET_WRONG,
                    peer + " closed the connection after this node's proof: it holds another cluster secret",
                    e);
        }
        if (!Hmac.verify(security.clusterSecret(), dialerProof, DIALER, dialerNonce, accepterNonce)) {
            socket.getOutputStream().write(new byte[] {WRONG_SECRET});
            throw new HandshakeException(Reason.SECRET_WRONG, peer + " does not hold this cluster's secret: refused");
        }
        socket.getOutputStream().write(new byte[] {OK});
        raw.setSoTimeout(0);
        return new Session(socket, raw, selected);
    }

    private static ByteBuffer header(byte selected, byte status, int extra) {
        return ByteBuffer.allocate(6 + extra).putInt(MAGIC).put(selected).put(status);
    }

    /** Tells the dialer why it is refused; best effort, the connection closes anyway. */
    private void refuse(Socket socket, byte status) {
        try {
            byte version = status == WRONG_VERSION ? ClusterProtocol.NUMBER : maximum;
            socket.getOutputStream().write(header(version, status, 0).array());
        } catch (IOException ignored) {
            // closing anyway
        }
    }

    /**
     * Lets the dialer read the TLS alert that refused it. With TLS 1.3 the dialer has finished its
     * side of the handshake before this side checks its certificate, so it may already be writing its
     * hello. Closing now, with its bytes unread, would reset the connection and the dialer would see
     * a broken pipe or a reset instead of the refusal. So this side ends its output after the alert
     * and reads until the dialer closes, for at most the handshake timeout; the caller then closes.
     */
    private void awaitClose(Socket raw) {
        long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeoutMillis);
        try {
            raw.shutdownOutput();
            InputStream in = raw.getInputStream();
            byte[] discarded = new byte[1024];
            while (System.nanoTime() < deadline && in.read(discarded) >= 0) {
                // the dialer's hello, never answered
            }
        } catch (IOException e) {
            // the dialer has gone: nothing left to protect
        }
    }

    private byte[] nonce() {
        byte[] nonce = new byte[NONCE];
        random.nextBytes(nonce);
        return nonce;
    }

    private static byte[] readFully(DataInputStream in, int length) throws IOException {
        byte[] bytes = new byte[length];
        in.readFully(bytes);
        return bytes;
    }

    private static byte readByte(DataInputStream in, String peer) throws IOException {
        try {
            return in.readByte();
        } catch (EOFException | SocketTimeoutException e) {
            throw new HandshakeException(
                    Reason.SECRET_WRONG, peer + " closed the connection instead of accepting this node's proof", e);
        }
    }
}
