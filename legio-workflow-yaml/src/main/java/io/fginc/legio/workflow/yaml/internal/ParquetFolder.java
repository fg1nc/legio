package io.fginc.legio.workflow.yaml.internal;

import io.fginc.legio.dataset.api.DataSink;
import io.fginc.legio.dataset.api.Row;
import io.fginc.legio.dataset.parquet.ParquetSchema;
import io.fginc.legio.dataset.parquet.ParquetSink;
import io.fginc.legio.dataset.parquet.ParquetType;
import io.fginc.legio.workflow.ExportDestination;
import java.io.IOException;
import java.net.URLDecoder;
import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/// The destination of the Parquet files of workflows, under [Folder].
public final class ParquetFolder implements ExportDestination {
    public static final String NAME = "parquet";
    /// Digits of a decimal column, as many as most tools read.
    public static final int PRECISION = 38;

    /// For discovery by [java.util.ServiceLoader].
    public ParquetFolder() {}

    /// {@return the target of an export, as [#open] reads it}
    ///
    /// @param decimals digits after the point of each decimal column, by name
    public static String target(String folder, boolean overwrite, List<Column> columns, Map<String, Integer> decimals) {
        var target = new StringBuilder("overwrite=" + overwrite);
        for (var column : columns) {
            target.append(',')
                    .append(URLEncoder.encode(column.name(), StandardCharsets.UTF_8))
                    .append('=')
                    .append(column.type());
            if (column.type() == Type.DECIMAL) target.append('.').append(decimals.get(column.name()));
        }
        return target.append(':').append(folder).toString();
    }

    @Override
    public String name() {
        return NAME;
    }

    @Override
    public DataSink<Row> open(String target) throws IOException {
        int colon = target.indexOf(':');
        var parts = target.substring(0, Math.max(0, colon)).split(",");
        if (parts.length < 2 || !parts[0].startsWith("overwrite=")) {
            throw new IllegalArgumentException("Not a target of a ParquetWriter step");
        }
        var columns = new ArrayList<ParquetSchema.Column>();
        for (String part : List.of(parts).subList(1, parts.length)) {
            int equal = part.indexOf('=');
            columns.add(column(
                    URLDecoder.decode(part.substring(0, equal), StandardCharsets.UTF_8), part.substring(equal + 1)));
        }
        var sink = ParquetSink.to(
                Folder.resolve(target.substring(colon + 1)).toUri().toString(),
                ParquetSchema.of(columns.toArray(ParquetSchema.Column[]::new)));
        return parts[0].endsWith("=true") ? sink.overwriting() : sink;
    }

    private static ParquetSchema.Column column(String name, String type) {
        int point = type.indexOf('.');
        if (point >= 0) {
            return ParquetSchema.optionalDecimal(name, PRECISION, Integer.parseInt(type.substring(point + 1)));
        }
        return ParquetSchema.optional(
                name,
                switch (Type.named(type)) {
                    case STRING -> ParquetType.STRING;
                    case LONG -> ParquetType.INT64;
                    case DOUBLE -> ParquetType.DOUBLE;
                    case BOOLEAN -> ParquetType.BOOLEAN;
                    case DATE -> ParquetType.DATE;
                    case DECIMAL -> throw new IllegalArgumentException("Not a target of a ParquetWriter step");
                });
    }

    /// Paths and rows, no password.
    @Override
    public String describe(Throwable failure) {
        return failure.getMessage();
    }
}
