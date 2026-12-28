package io.fginc.legio.spi;

import java.util.List;

/**
 * Finds addresses where other nodes of the cluster may listen: a static list, multicast, DNS, a
 * cloud or Kubernetes API... Answers may include unreachable addresses and this node itself.
 */
public interface Discovery extends AutoCloseable {

    /// {@return candidate addresses, looked up again at each call} May block briefly.
    List<Address> candidates();

    @Override
    default void close() {}
}
