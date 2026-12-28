package io.fginc.legio.internal.cluster;

import io.fginc.legio.spi.Address;
import io.fginc.legio.spi.Discovery;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;

/** Asks several discoveries in turn and keeps the first occurrence of each address. */
public final class CompositeDiscovery implements Discovery {

    private final List<Discovery> parts;

    public CompositeDiscovery(List<Discovery> parts) {
        this.parts = List.copyOf(parts);
    }

    @Override
    public List<Address> candidates() {
        Set<Address> all = new LinkedHashSet<>();
        for (Discovery d : parts) {
            all.addAll(d.candidates());
        }
        return new ArrayList<>(all);
    }

    @Override
    public void close() {
        parts.forEach(Discovery::close);
    }
}
