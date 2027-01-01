package io.fginc.legio.workflow;

import io.fginc.legio.engine.Codec;
import io.fginc.legio.engine.Fields;
import io.fginc.legio.spi.BoundedInput;
import java.io.DataInput;
import java.io.DataOutput;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

/// The file a workflow was described in, kept with it for the operator pages.
///
/// It changes nothing to what runs: the same workflow submitted again with another source keeps the first one.
/// Every operator can read it, so a file never holds a password.
///
/// @param name name of the workflow as the file writes it, before the values are put in. The runs of one file share
///     it
/// @param text the file, as it was submitted
/// @param values one for each parameter of the file, in its order
/// @param steps in the order of the file
public record WorkflowSource(String name, String text, List<Value> values, List<Step> steps) {
    /// Most bytes it can take once encoded.
    static final int MAX_BYTES = 8 * 1024 * 1024;

    private static final int MAGIC = 0x4c475753;
    private static final int VERSION = 1;

    /// Copies the lists.
    public WorkflowSource {
        Objects.requireNonNull(name, "name");
        Objects.requireNonNull(text, "text");
        values = List.copyOf(values);
        steps = List.copyOf(steps);
    }

    /// A parameter of the file.
    ///
    /// @param text its value in this run
    /// @param given false when it is the default value of the file
    public record Value(String name, String text, boolean given) {}

    /// A step of the file, which is not always one of the workflow: the rows go through a light step, such as a
    /// filter, while another one is computed.
    ///
    /// @param name its name in the file
    /// @param type its type in the file
    /// @param line first line, from 1
    /// @param lastLine last line
    /// @param reads steps it reads, each with its output after a dot when the file names one
    /// @param computedBy steps of the workflow that compute it. Empty for one that only names an input
    public record Step(String name, String type, int line, int lastLine, List<String> reads, List<String> computedBy) {
        /// Copies the lists.
        public Step {
            reads = List.copyOf(reads);
            computedBy = List.copyOf(computedBy);
        }
    }

    // --- bytes

    /// @throws IllegalArgumentException over [#MAX_BYTES]
    byte[] encode() {
        byte[] bytes = Codec.encode(out -> {
            out.writeInt(MAGIC);
            out.writeInt(VERSION);
            write(out, name);
            write(out, text);
            out.writeInt(values.size());
            for (var value : values) {
                write(out, value.name());
                write(out, value.text());
                out.writeBoolean(value.given());
            }
            out.writeInt(steps.size());
            for (var step : steps) {
                write(out, step.name());
                write(out, step.type());
                out.writeInt(step.line());
                out.writeInt(step.lastLine());
                write(out, step.reads());
                write(out, step.computedBy());
            }
        });
        if (bytes.length > MAX_BYTES) {
            throw new IllegalArgumentException("The file of the workflow and its values take " + bytes.length
                    + " bytes, over the limit of " + MAX_BYTES + ": shorten them");
        }
        return bytes;
    }

    /// Whether these bytes come from [#encode], and not from a definition.
    static boolean is(byte[] bytes) {
        return bytes.length >= Integer.BYTES && java.nio.ByteBuffer.wrap(bytes).getInt() == MAGIC;
    }

    /// @throws IllegalArgumentException if the bytes are not a source of this version
    static WorkflowSource decode(byte[] bytes) {
        try {
            return Codec.decodeExact(bytes, WorkflowSource::read);
        } catch (UncheckedIOException malformed) {
            throw new IllegalArgumentException(
                    "Not a readable source: " + malformed.getCause().getMessage(), malformed);
        }
    }

    private static WorkflowSource read(DataInput in) throws IOException {
        if (in.readInt() != MAGIC) throw new IOException("these bytes are something else");
        int version = in.readInt();
        if (version != VERSION) throw new IOException("format " + version + ", this member reads format " + VERSION);
        String name = readText(in);
        String text = readText(in);
        var values = new ArrayList<Value>();
        for (int i = BoundedInput.count(in, 9); i > 0; i--) {
            values.add(new Value(readText(in), readText(in), in.readBoolean()));
        }
        var steps = new ArrayList<Step>();
        for (int i = BoundedInput.count(in, 24); i > 0; i--) {
            steps.add(new Step(readText(in), readText(in), in.readInt(), in.readInt(), readTexts(in), readTexts(in)));
        }
        return new WorkflowSource(name, text, values, steps);
    }

    /// `writeUTF` refuses a long text.
    private static void write(DataOutput out, String text) throws IOException {
        Fields.writeBytes(out, text.getBytes(StandardCharsets.UTF_8));
    }

    private static void write(DataOutput out, List<String> texts) throws IOException {
        out.writeInt(texts.size());
        for (String text : texts) write(out, text);
    }

    private static String readText(DataInput in) throws IOException {
        byte[] text = Fields.readBytes(in);
        if (text == null) throw new IOException("a text is missing");
        return new String(text, StandardCharsets.UTF_8);
    }

    private static List<String> readTexts(DataInput in) throws IOException {
        var texts = new ArrayList<String>();
        for (int i = BoundedInput.count(in, 4); i > 0; i--) texts.add(readText(in));
        return texts;
    }
}
