package io.fginc.legio.stream.kafka;

import io.fginc.legio.spi.Connector;
import io.fginc.legio.spi.ServiceDirectory.Capability;
import io.fginc.legio.stream.api.Streams;

/// Advertises Kafka codecs on streaming members without opening a broker connection.
public final class KafkaConnector implements Connector {
    static final Capability KAFKA = new Capability("stream.kafka", 1);

    /// Creates a stateless descriptor for the service loader.
    public KafkaConnector() {}

    @Override
    public Capability service() {
        return Streams.SERVICE;
    }

    @Override
    public Capability capability() {
        return KAFKA;
    }
}
