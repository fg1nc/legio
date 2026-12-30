package io.fginc.legio.sample;

import io.fginc.legio.batch.DurableBatch;

/// The computation of a parent module, around the code of its user.
public record Shocks(Shock shock) implements DurableBatch.Function<Long> {
    @Override
    public Long apply(long index, DurableBatch.Sources sources) {
        return shock.apply(index);
    }
}
