package io.fginc.legio.sample;

import java.io.Serializable;

/// What a parent module asks its users to implement, in a package that ordinary batches do not see.
public interface Shock extends Serializable {
    long apply(long index);
}
