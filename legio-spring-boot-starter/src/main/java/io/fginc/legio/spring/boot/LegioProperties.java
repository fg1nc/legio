package io.fginc.legio.spring.boot;

import io.fginc.legio.LegioConfig;
import java.nio.file.Path;
import java.util.List;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;

/**
 * Settings of the embedded node. Discovery is opt-in so unrelated applications stay isolated.
 *
 * @param enabled whether to start a node when the application supplies none
 * @param clusterName name shared by the members of a cluster
 * @param bindAddress address to listen on, defaulting to loopback
 * @param port first TCP port to bind
 * @param portAutoIncrement whether to try subsequent ports when the first is busy
 * @param seeds initial addresses of other members, as host or host:port
 * @param multicast whether to discover members via multicast
 * @param backupCount number of extra copies per partition
 * @param dataDir directory for the member identity and persistent data
 * @param clusterSecret shared secret for member authentication
 * @param javaSerializationAllow classes or patterns ({@code com.acme.*}) Java deserialization accepts
 *     besides the JDK and Legio, such as the {@code Serializable} values of a Spring cache
 */
@ConfigurationProperties("legio")
public record LegioProperties(
        @DefaultValue("true") boolean enabled,
        @DefaultValue("legio") String clusterName,
        @DefaultValue("127.0.0.1") String bindAddress,
        @DefaultValue("5701") int port,
        @DefaultValue("true") boolean portAutoIncrement,
        List<String> seeds,
        @DefaultValue("false") boolean multicast,
        @DefaultValue("1") int backupCount,
        Path dataDir,
        String clusterSecret,
        List<String> javaSerializationAllow) {

    /// Captures bound node properties. An omitted seed list becomes an empty list.
    ///
    /// @param enabled whether to start a node when the application supplies none
    /// @param clusterName name shared by the members of a cluster
    /// @param bindAddress address to listen on, defaulting to loopback
    /// @param port first TCP port to bind
    /// @param portAutoIncrement whether to try subsequent ports when the first is busy
    /// @param seeds initial addresses of other members, as host or host:port
    /// @param multicast whether to discover members via multicast
    /// @param backupCount number of extra copies per partition
    /// @param dataDir directory for the member identity and persistent data
    /// @param clusterSecret shared secret for member authentication
    /// @param javaSerializationAllow classes or patterns Java deserialization accepts besides the JDK and
    /// Legio
    public LegioProperties {
        seeds = seeds == null ? List.of() : List.copyOf(seeds);
        javaSerializationAllow = javaSerializationAllow == null ? List.of() : List.copyOf(javaSerializationAllow);
    }

    LegioConfig toConfig() {
        return toBuilder().build();
    }

    LegioConfig.Builder toBuilder() {
        var builder = LegioConfig.builder()
                .clusterName(clusterName)
                .bindAddress(bindAddress)
                .port(port)
                .portAutoIncrement(portAutoIncrement)
                .seeds(seeds.toArray(String[]::new))
                .multicast(multicast)
                .backupCount(backupCount);
        if (dataDir != null) builder.dataDir(dataDir);
        if (clusterSecret != null) builder.clusterSecret(clusterSecret);
        if (!javaSerializationAllow.isEmpty())
            builder.javaSerializationAllow(javaSerializationAllow.toArray(String[]::new));
        return builder;
    }

    @Override
    public String toString() {
        // Never log the cluster secret.
        return "LegioProperties[clusterName=" + clusterName + ", port=" + port + "]";
    }
}
