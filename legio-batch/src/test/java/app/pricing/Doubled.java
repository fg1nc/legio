package app.pricing;

import io.fginc.legio.sample.Shock;
import io.fginc.legio.sample.below.Hidden;

/// Written against the package of a parent module. `peek` reaches a package below it.
public record Doubled(boolean peek) implements Shock {
    @Override
    public long apply(long index) {
        if (!Doubled.class.getClassLoader().getName().equals("legio-frozen")) {
            throw new AssertionError("The class of the member was used");
        }
        return peek ? Hidden.value() : 2 * index;
    }
}
