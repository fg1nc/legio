package io.fginc.legio.dataset.api;

import io.fginc.legio.engine.Fields;
import io.fginc.legio.spi.BoundedInput;
import java.io.*;
import java.util.*;

public final class Records {
    private Records() {}

    public static void writeRecords(DataOutput out, List<Record> records) throws IOException {
        out.writeInt(records.size());
        for (Record r : records) {
            Fields.writeBytes(out, r.key());
            Fields.writeBytes(out, r.value());
        }
    }

    public static List<Record> readRecords(DataInput in) throws IOException {
        int n = BoundedInput.count(in, 1);
        List<Record> records = new ArrayList<>(n);
        for (int i = 0; i < n; i++) {
            records.add(new Record(Fields.readBytes(in), Fields.readBytes(in)));
        }
        return records;
    }
}
