package io.fginc.legio.workflow.yaml.internal;

import io.fginc.legio.dataset.api.DataSink;
import io.fginc.legio.dataset.api.Row;
import io.fginc.legio.dataset.csv.CsvSink;
import io.fginc.legio.workflow.ExportDestination;
import java.io.IOException;

/// The destination of the CSV files of workflows, under [Folder].
public final class CsvFolder implements ExportDestination {
    public static final String NAME = "csv";

    /// For discovery by [java.util.ServiceLoader].
    public CsvFolder() {}

    /// {@return the target of an export, as [#open] reads it} The options come first, since a path can hold any
    /// character.
    public static String target(String folder, char delimiter, boolean header, boolean overwrite) {
        return "delimiter=" + (int) delimiter + ",header=" + header + ",overwrite=" + overwrite + ":" + folder;
    }

    @Override
    public String name() {
        return NAME;
    }

    @Override
    public DataSink<Row> open(String target) throws IOException {
        int colon = target.indexOf(':');
        var options = target.substring(0, Math.max(0, colon)).split(",");
        if (options.length != 3) throw new IllegalArgumentException("Not a target of a CsvWriter step");
        var sink = CsvSink.to(
                        Folder.resolve(target.substring(colon + 1)).toUri().toString())
                .delimiter((char) Integer.parseInt(value(options[0])))
                .header(Boolean.parseBoolean(value(options[1])));
        return Boolean.parseBoolean(value(options[2])) ? sink.overwriting() : sink;
    }

    private static String value(String option) {
        return option.substring(option.indexOf('=') + 1);
    }

    /// Paths and rows, no password.
    @Override
    public String describe(Throwable failure) {
        return failure.getMessage();
    }
}
