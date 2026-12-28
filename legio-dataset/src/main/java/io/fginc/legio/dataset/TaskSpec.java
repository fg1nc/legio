package io.fginc.legio.dataset;

import io.fginc.legio.Member;
import io.fginc.legio.dataset.api.JobPlan;
import io.fginc.legio.engine.Codec;
import io.fginc.legio.engine.Fields;
import io.fginc.legio.spi.BoundedInput;
import java.io.DataInput;
import java.io.DataOutput;
import java.io.IOException;
import java.util.ArrayList;
import java.util.List;

/**
 * What a member is asked to compute: some partitions of one stage, and where the map outputs of
 * the shuffles the stage reads are.
 *
 * @param coordinator uuid of the member that coordinates the job
 * @param attempt     identifies this run of these tasks; names the map outputs they write
 * @param outputs     for each input of the stage, in order, the map outputs of the shuffle it reads (empty
 *                    for an input that reads none)
 * @param units       the {@link Adaptation.Unit units} among {@code partitions}, for a stage the coordinator
 *                    adapted: each of {@code partitions} not listed is that partition alone
 */
record TaskSpec(
        String job,
        String coordinator,
        JobPlan.Stage stage,
        int[] partitions,
        long attempt,
        List<List<Location>> outputs,
        List<Adaptation.Unit> units) {

    TaskSpec {
        stage = stage.forPartitions(partitions);
        outputs = outputs.stream().map(List::copyOf).toList();
        units = List.copyOf(units);
        if (outputs.size() != stage.inputs().size()) {
            throw new IllegalArgumentException("One list of map outputs per input");
        }
    }

    /** Partitions of {@code stage}, each computed alone. */
    TaskSpec(
            String job,
            String coordinator,
            JobPlan.Stage stage,
            int[] partitions,
            long attempt,
            List<List<Location>> outputs) {
        this(job, coordinator, stage, partitions, attempt, outputs, List.of());
    }

    /** What {@code id}, one of {@link #partitions}, stands for. */
    Adaptation.Unit unit(int id) {
        for (Adaptation.Unit u : units) {
            if (u.id() == id) {
                return u;
            }
        }
        return Adaptation.Unit.whole(id);
    }

    /** A committed map output: on {@code member}, run {@code attempt}. */
    record Location(int mapPartition, Member member, long attempt) {}

    byte[] encode() {
        return Codec.encode(out -> {
            out.writeUTF(job);
            out.writeUTF(coordinator);
            JobPlan.writeStage(out, stage);
            out.writeInt(partitions.length);
            for (int p : partitions) {
                out.writeInt(p);
            }
            out.writeLong(attempt);
            out.writeInt(outputs.size());
            for (List<Location> input : outputs) {
                writeLocations(out, input);
            }
            out.writeInt(units.size());
            for (Adaptation.Unit u : units) {
                out.writeInt(u.id());
                out.writeInt(u.partitions().length);
                for (int p : u.partitions()) {
                    out.writeInt(p);
                }
                out.writeInt(u.piece());
                out.writeInt(u.pieces());
            }
        });
    }

    static TaskSpec decode(byte[] bytes) {
        return Codec.decode(bytes, in -> {
            String job = in.readUTF();
            String coordinator = in.readUTF();
            JobPlan.Stage stage = JobPlan.readStage(in);
            int[] partitions = new int[BoundedInput.count(in, 4)];
            for (int i = 0; i < partitions.length; i++) {
                partitions[i] = in.readInt();
            }
            long attempt = in.readLong();
            int inputs = BoundedInput.count(in, 1);
            List<List<Location>> outputs = new ArrayList<>(inputs);
            for (int i = 0; i < inputs; i++) {
                outputs.add(readLocations(in));
            }
            List<Adaptation.Unit> units = Fields.appended(in, TaskSpec::readUnits, List.of());
            return new TaskSpec(job, coordinator, stage, partitions, attempt, outputs, units);
        });
    }

    private static void writeLocations(DataOutput out, List<Location> locations) throws IOException {
        out.writeInt(locations.size());
        for (Location l : locations) {
            out.writeInt(l.mapPartition());
            Fields.writeMember(out, l.member());
            out.writeLong(l.attempt());
        }
    }

    private static List<Adaptation.Unit> readUnits(DataInput in) throws IOException {
        int n = BoundedInput.count(in, 1);
        List<Adaptation.Unit> units = new ArrayList<>(n);
        for (int i = 0; i < n; i++) {
            int id = in.readInt();
            int[] partitions = new int[BoundedInput.count(in, 4)];
            for (int k = 0; k < partitions.length; k++) {
                partitions[k] = in.readInt();
            }
            units.add(new Adaptation.Unit(id, partitions, in.readInt(), in.readInt()));
        }
        return units;
    }

    private static List<Location> readLocations(DataInput in) throws IOException {
        int n = BoundedInput.count(in, 1);
        List<Location> locations = new ArrayList<>(n);
        for (int i = 0; i < n; i++) {
            locations.add(new Location(in.readInt(), Fields.readMember(in), in.readLong()));
        }
        return locations;
    }
}
