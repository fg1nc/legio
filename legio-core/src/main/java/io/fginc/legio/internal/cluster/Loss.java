package io.fginc.legio.internal.cluster;

import io.fginc.legio.Member;
import java.net.URLDecoder;
import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Base64;
import java.util.BitSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.TreeSet;
import java.util.stream.Collectors;

/**
 * Partitions of the persistent maps whose copies were all on the same members, when none of these came
 * back with its data after a restart of the whole cluster. Every member refuses them until one of the
 * holders comes back, or an operator accepts the detection.
 *
 * @param detection  names the restart that found the loss: one member gives the same to all it finds
 * @param held       the maps of a holder that started empty after this date are not those that were lost
 * @param holders    the members that held the copies, sorted by uuid
 * @param partitions the partitions
 */
public record Loss(String detection, long held, List<Member> holders, Set<Integer> partitions) {

    /** Longest text {@link #encode} gives, in characters. */
    static final int MAX_LENGTH = 60_000;

    private static final String BETWEEN_LOSSES = ";";
    private static final String BETWEEN_FIELDS = ",";

    public Loss {
        Objects.requireNonNull(detection, "detection");
        holders = List.copyOf(holders);
        partitions = Set.copyOf(partitions);
    }

    /** Names this loss: two members that know the same key know the same loss. */
    public String key() {
        return detection + "/" + holders.stream().map(Member::uuid).collect(Collectors.joining(","));
    }

    public boolean heldBy(String uuid) {
        return holders.stream().anyMatch(m -> m.uuid().equals(uuid));
    }

    /**
     * The losses as one line without {@code ':'}, tab nor space. Beyond {@link #MAX_LENGTH}, the last
     * ones are left out: only the members that already know them refuse their partitions.
     */
    public static String encode(List<Loss> losses) {
        StringBuilder text = new StringBuilder();
        for (Loss loss : losses) {
            BitSet bits = new BitSet();
            loss.partitions.forEach(bits::set);
            List<String> fields = new ArrayList<>(List.of(
                    loss.detection,
                    Long.toString(loss.held),
                    Base64.getUrlEncoder().withoutPadding().encodeToString(bits.toByteArray())));
            for (Member m : loss.holders) {
                fields.add(URLEncoder.encode(m.uuid(), StandardCharsets.UTF_8));
                fields.add(URLEncoder.encode(m.host(), StandardCharsets.UTF_8));
                fields.add(Integer.toString(m.port()));
            }
            String one = String.join(BETWEEN_FIELDS, fields);
            if (text.length() + 1 + one.length() > MAX_LENGTH) {
                break;
            }
            text.append(text.isEmpty() ? "" : BETWEEN_LOSSES).append(one);
        }
        return text.toString();
    }

    /**
     * Reads what {@link #encode} wrote.
     *
     * @throws IllegalArgumentException when {@code text} is malformed
     */
    public static List<Loss> decode(String text) {
        List<Loss> losses = new ArrayList<>();
        for (String one : text.split(BETWEEN_LOSSES, -1)) {
            String[] fields = one.split(BETWEEN_FIELDS, -1);
            if (fields.length < 6 || fields.length % 3 != 0) {
                throw new IllegalArgumentException("malformed loss");
            }
            List<Member> holders = new ArrayList<>();
            for (int i = 3; i < fields.length; i += 3) {
                holders.add(new Member(
                        URLDecoder.decode(fields[i], StandardCharsets.UTF_8),
                        URLDecoder.decode(fields[i + 1], StandardCharsets.UTF_8),
                        Integer.parseInt(fields[i + 2]),
                        false));
            }
            Set<Integer> partitions = BitSet.valueOf(Base64.getUrlDecoder().decode(fields[2])).stream()
                    .boxed()
                    .collect(Collectors.toCollection(TreeSet::new));
            losses.add(new Loss(fields[0], Long.parseLong(fields[1]), holders, partitions));
        }
        return List.copyOf(losses);
    }
}
