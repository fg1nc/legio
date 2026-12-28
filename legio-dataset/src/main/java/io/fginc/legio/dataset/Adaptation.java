package io.fginc.legio.dataset;

import io.fginc.legio.dataset.api.AdaptiveExecution;
import java.io.DataInput;
import java.io.DataOutput;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * How a stage that reads only shuffles runs once the sizes of their blocks are known: its partitions
 * cut into <em>units</em>, one task's work each. A unit reads several small partitions held by the same
 * member, one partition, or one piece of a skewed partition: the records of the keys that
 * {@link #pieceOf} sends to that piece.
 *
 * <p>Units are numbered from 0 in the order of their first partition, a split partition's pieces one
 * after the other. The job's state records the units computed under these numbers, and a map output
 * of the stage is named by its unit. The decision itself is small: the group of each partition and
 * the pieces of each group, no size.
 *
 * @param groupOf for each partition of the stage, its group; groups are numbered by first partition
 * @param pieces  for each group, the pieces it is split into: 1, or more for a group of one partition
 */
public record Adaptation(int[] groupOf, int[] pieces) {

    /** Most pieces a skewed partition is split into. */
    static final int MAX_PIECES = 64;

    public Adaptation {
        groupOf = groupOf.clone();
        pieces = pieces.clone();
        int[] members = new int[pieces.length];
        for (int g : groupOf) {
            if (g < 0 || g >= pieces.length) {
                throw new IllegalArgumentException("No group " + g);
            }
            members[g]++;
        }
        for (int g = 0; g < pieces.length; g++) {
            if (members[g] == 0 || pieces[g] < 1 || (pieces[g] > 1 && members[g] > 1)) {
                throw new IllegalArgumentException("Group " + g + " of " + members[g] + " partitions in " + pieces[g]);
            }
        }
    }

    /**
     * What one task computes: the records of {@code partitions} read together, or, when {@code pieces}
     * is more than 1, piece {@code piece} of its single partition.
     *
     * @param id unit number, in place of a partition number in the job's state and map outputs
     */
    public record Unit(int id, int[] partitions, int piece, int pieces) {

        /** Partition {@code p} alone: how a stage runs without adaptation. */
        static Unit whole(int p) {
            return new Unit(p, new int[] {p}, 0, 1);
        }

        boolean single() {
            return partitions.length == 1 && pieces == 1;
        }

        @Override
        public boolean equals(Object o) {
            return o instanceof Unit u
                    && id == u.id
                    && piece == u.piece
                    && pieces == u.pieces
                    && Arrays.equals(partitions, u.partitions);
        }

        @Override
        public int hashCode() {
            return 31 * (31 * id + piece) + Arrays.hashCode(partitions);
        }

        @Override
        public String toString() {
            return "Unit[" + id + ": " + Arrays.toString(partitions)
                    + (pieces > 1 ? " piece " + piece + "/" + pieces : "") + "]";
        }
    }

    /** The units, by number. */
    public List<Unit> units() {
        List<List<Integer>> members = new ArrayList<>();
        for (int g = 0; g < pieces.length; g++) {
            members.add(new ArrayList<>());
        }
        for (int p = 0; p < groupOf.length; p++) {
            members.get(groupOf[p]).add(p);
        }
        List<Unit> units = new ArrayList<>();
        for (int g = 0; g < pieces.length; g++) {
            int[] partitions =
                    members.get(g).stream().mapToInt(Integer::intValue).toArray();
            for (int i = 0; i < pieces[g]; i++) {
                units.add(new Unit(units.size(), partitions, i, pieces[g]));
            }
        }
        return units;
    }

    /** How many units there are. */
    int unitCount() {
        return Arrays.stream(pieces).sum();
    }

    /** Partitions read with others in one unit. */
    int coalesced() {
        return groupOf.length - pieces.length;
    }

    /** Partitions split in pieces. */
    int split() {
        return (int) Arrays.stream(pieces).filter(k -> k > 1).count();
    }

    /** The piece, out of {@code pieces}, that the record of {@code key} goes to: a hash unrelated to the partition's. */
    static int pieceOf(byte[] key, int pieces) {
        int h = 0x811c9dc5;
        if (key != null) {
            for (byte b : key) {
                h = (h ^ (b & 0xff)) * 0x01000193;
            }
        }
        h ^= h >>> 15;
        h *= 0x2c1b3c6d;
        h ^= h >>> 12;
        return Math.floorMod(h, pieces);
    }

    // --- the decision ---------------------------------------------------------------------------

    /** A map output of a shuffle the stage reads: the member keeping it and the size of each block. */
    record Output(String member, long[] sizes) {}

    /**
     * Decides how a stage of {@code partitions} partitions runs, from the outputs of the shuffles it
     * reads; {@code null} when it should run as planned. Small partitions are grouped by the member
     * that holds most of their bytes, so that a group reads where its data is; a group stays under the
     * target size, itself small enough to keep {@code members × parallelism} tasks busy. Empty
     * partitions go together. A skewed partition is split in pieces of about the target size.
     *
     * @param members  the data members' uuids, in the view's order: breaks ties between holders
     * @param skewable whether a partition may be split (its stage combines records by key)
     */
    static Adaptation decide(
            int partitions,
            List<Output> outputs,
            List<String> members,
            int parallelism,
            boolean skewable,
            AdaptiveExecution settings) {
        if (!settings.adaptive() || partitions < 2 || members.isEmpty()) {
            return null;
        }
        long[] bytes = new long[partitions];
        Map<String, long[]> held = new LinkedHashMap<>();
        for (Output output : outputs) {
            if (output.sizes().length != partitions) {
                return null;
            }
            long[] mine = held.computeIfAbsent(output.member(), m -> new long[partitions]);
            for (int p = 0; p < partitions; p++) {
                mine[p] += output.sizes()[p];
                bytes[p] += output.sizes()[p];
            }
        }
        int slots = Math.max(1, members.size() * Math.max(1, parallelism));
        long[] sorted = bytes.clone();
        Arrays.sort(sorted);
        long median = (sorted[(partitions - 1) / 2] + sorted[partitions / 2]) / 2;

        int[] split = new int[partitions];
        long rest = 0;
        for (int p = 0; p < partitions; p++) {
            if (skewable && bytes[p] >= settings.skewMinBytes() && bytes[p] > settings.skewFactor() * median) {
                long piece = Math.max(Math.min(settings.targetPartitionBytes(), Math.max(median, 1)), 1);
                long wanted = Math.max(2, (bytes[p] + piece - 1) / piece);
                split[p] = (int) Math.min(wanted, Math.min(MAX_PIECES, Math.max(2, slots)));
            } else {
                rest += bytes[p];
            }
        }
        long target = Math.max(1, Math.min(settings.targetPartitionBytes(), (rest + slots - 1) / slots));

        // Partitions by holder: the member keeping most of their bytes, ties to the view's order.
        Map<String, Integer> rank = new HashMap<>();
        for (int i = 0; i < members.size(); i++) {
            rank.put(members.get(i), i);
        }
        Map<String, List<Integer>> byHolder = new LinkedHashMap<>();
        List<Integer> empty = new ArrayList<>();
        List<int[]> groups = new ArrayList<>();
        for (int p = 0; p < partitions; p++) {
            if (split[p] > 0) {
                groups.add(new int[] {p});
                continue;
            }
            String holder = null;
            long most = 0;
            for (Map.Entry<String, long[]> e : held.entrySet()) {
                long b = e.getValue()[p];
                if (b > most
                        || (b == most
                                && b > 0
                                && rank.getOrDefault(e.getKey(), Integer.MAX_VALUE)
                                        < rank.getOrDefault(holder, Integer.MAX_VALUE))) {
                    holder = e.getKey();
                    most = b;
                }
            }
            if (holder == null) {
                empty.add(p);
            } else {
                byHolder.computeIfAbsent(holder, h -> new ArrayList<>()).add(p);
            }
        }
        for (List<Integer> owned : byHolder.values()) {
            pack(owned, bytes, target, groups);
        }
        pack(empty, bytes, target, groups);

        if (groups.size() == partitions && Arrays.stream(split).allMatch(k -> k == 0)) {
            return null;
        }
        groups.sort(Comparator.comparingInt(g -> g[0]));
        int[] groupOf = new int[partitions];
        int[] pieces = new int[groups.size()];
        for (int g = 0; g < groups.size(); g++) {
            for (int p : groups.get(g)) {
                groupOf[p] = g;
            }
            pieces[g] = groups.get(g).length == 1 ? Math.max(1, split[groups.get(g)[0]]) : 1;
        }
        return new Adaptation(groupOf, pieces);
    }

    /** Groups {@code owned}, in order, into runs of at most {@code target} bytes (a larger partition alone). */
    private static void pack(List<Integer> owned, long[] bytes, long target, List<int[]> groups) {
        List<Integer> group = new ArrayList<>();
        long size = 0;
        for (int p : owned) {
            if (!group.isEmpty() && size + bytes[p] > target) {
                groups.add(group.stream().mapToInt(Integer::intValue).toArray());
                group.clear();
                size = 0;
            }
            group.add(p);
            size += bytes[p];
        }
        if (!group.isEmpty()) {
            groups.add(group.stream().mapToInt(Integer::intValue).toArray());
        }
    }

    // --- encoding -------------------------------------------------------------------------------

    /** Written as variable-length numbers: a byte per partition while there are fewer than 128 groups. */
    void write(DataOutput out) throws IOException {
        writeNumber(out, groupOf.length);
        for (int g : groupOf) {
            writeNumber(out, g);
        }
        writeNumber(out, pieces.length);
        for (int k : pieces) {
            writeNumber(out, k);
        }
    }

    static Adaptation read(DataInput in) throws IOException {
        int[] groupOf = new int[readNumber(in)];
        for (int p = 0; p < groupOf.length; p++) {
            groupOf[p] = readNumber(in);
        }
        int[] pieces = new int[readNumber(in)];
        for (int g = 0; g < pieces.length; g++) {
            pieces[g] = readNumber(in);
        }
        return new Adaptation(groupOf, pieces);
    }

    private static void writeNumber(DataOutput out, int n) throws IOException {
        while ((n & ~0x7f) != 0) {
            out.writeByte((n & 0x7f) | 0x80);
            n >>>= 7;
        }
        out.writeByte(n);
    }

    private static int readNumber(DataInput in) throws IOException {
        int n = 0;
        for (int shift = 0; shift < 35; shift += 7) {
            int b = in.readUnsignedByte();
            n |= (b & 0x7f) << shift;
            if ((b & 0x80) == 0) {
                return n;
            }
        }
        throw new IOException("Malformed number");
    }

    @Override
    public boolean equals(Object o) {
        return o instanceof Adaptation a && Arrays.equals(groupOf, a.groupOf) && Arrays.equals(pieces, a.pieces);
    }

    @Override
    public int hashCode() {
        return 31 * Arrays.hashCode(groupOf) + Arrays.hashCode(pieces);
    }

    @Override
    public String toString() {
        return "Adaptation" + units();
    }
}
