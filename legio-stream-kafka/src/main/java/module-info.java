/**
 * Stream sources and sinks for Kafka topics, through kafka-clients; see {@code io.fginc.legio.StreamSource}
 * and {@code io.fginc.legio.StreamSink}.
 */
@SuppressWarnings({"requires-automatic", "requires-transitive-automatic"}) // kafka-clients, by its jar's name
module io.fginc.legio.stream.kafka {
    requires transitive io.fginc.legio.stream.client;
    requires transitive kafka.clients;
    requires org.slf4j;

    exports io.fginc.legio.stream.kafka;

    provides io.fginc.legio.spi.Connector with
            io.fginc.legio.stream.kafka.KafkaConnector;
}
