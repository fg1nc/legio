package io.fginc.legio.internal.net;

/**
 * The number of what the members of a cluster say to each other: the messages with their fields and
 * codes, the CP commands, and what they mean. The first bytes of every connection carry it
 * ({@link PeerHandshake}), and both sides need the same one: a peer with another number is refused
 * before any message, and a member that meets one while it joins does not start.
 *
 * <p>Raise {@link #NUMBER} by one, once per release, as soon as that release adds or changes a
 * message, a field, a code or a CP command, even at the end of a message. Two releases that keep the
 * number can share a cluster, so their members can be replaced one by one.
 *
 * <p>Legio 0.9.0 sends 1 and accepts 1 and 2 (they only named its frame formats): it refuses 3 and
 * above, and this version refuses what it sends. The frame format is negotiated apart, see
 * {@link FrameVersion}.
 */
public final class ClusterProtocol {

    // Protocol 3 (0.10.0) acknowledges Destroy on the primary alone. Callers now depend on
    // confirmation by all copies and on the recorded outcome of a repeated destroy request.
    /** What this version speaks; at most 127. */
    public static final byte NUMBER = 4;

    private static final byte LAST_OF_0_9_0 = 2;
    private static final String GUIDE = "https://docs.getlegio.dev/upgrade/";

    private ClusterProtocol() {}

    /** The version of the jar; {@code dev} when running from classes (IDE, tests). */
    public static String release() {
        String version = ClusterProtocol.class.getPackage().getImplementationVersion();
        return version != null ? version : "dev";
    }

    /** Why {@code peer}, which speaks {@code number}, and this member stay apart, and what to do. */
    public static HandshakeException refusal(String peer, byte number) {
        String other = switch (Byte.toUnsignedInt(number)) {
            case 1, LAST_OF_0_9_0 -> "Legio 0.9.0";
            case 3 -> "Legio 0.10.0";
            default -> "another version of Legio";
        };
        return new HandshakeException(
                HandshakeException.Reason.VERSION,
                peer + " runs " + other + " (cluster protocol " + number + ") and this member runs Legio " + release()
                        + " (cluster protocol " + NUMBER + "): they cannot share a cluster. Stop every member, then"
                        + " start them all on the same version: " + GUIDE);
    }
}
