package io.fginc.legio.workflow.yaml.internal;

import io.fginc.legio.dataset.api.Row;
import java.io.Serializable;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

/// What a step keeps for one key. The key holds some columns of a row, by name.
///
/// @param copies times this row comes
/// @param rest the other columns, in the order of the row
public record Stored(long copies, List<Object> rest) implements Serializable {
    public Stored {
        rest = Collections.unmodifiableList(new ArrayList<>(rest));
    }

    /// The same row, as many times as both together.
    Stored plus(Stored other) {
        return new Stored(Math.addExact(copies, other.copies), rest);
    }

    /// @param columns names of all the columns
    Row row(List<String> columns, Row key) {
        if (rest.isEmpty() && key.columns().equals(columns)) return new Row(columns, key.values());
        var values = new ArrayList<>(columns.size());
        var others = rest.iterator();
        for (String name : columns) {
            int place = key.columns().indexOf(name);
            values.add(place < 0 ? others.next() : key.get(place));
        }
        return new Row(columns, values);
    }
}
