package io.fginc.legio.workflow.yaml.internal;

import java.io.Serializable;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

/// What a step keeps for one key. The key holds the first columns of a row.
///
/// @param copies times this row comes
/// @param rest the columns after those of the key
public record Stored(long copies, List<Object> rest) implements Serializable {
    public Stored {
        rest = Collections.unmodifiableList(new ArrayList<>(rest));
    }
}
