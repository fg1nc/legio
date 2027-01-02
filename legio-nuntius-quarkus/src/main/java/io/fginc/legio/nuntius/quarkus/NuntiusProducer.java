package io.fginc.legio.nuntius.quarkus;

import io.fginc.legio.nuntius.Nuntius;
import io.fginc.legio.nuntius.NuntiusConfig;
import jakarta.annotation.Priority;
import jakarta.enterprise.context.Dependent;
import jakarta.enterprise.inject.Disposes;
import jakarta.enterprise.inject.Instance;
import jakarta.enterprise.inject.Produces;
import jakarta.enterprise.inject.Reserve;
import jakarta.inject.Named;
import jakarta.inject.Singleton;
import javax.net.ssl.SSLContext;
import org.eclipse.microprofile.config.ConfigProvider;

/** Quarkus ArC producer for the remote Legio client. */
@Dependent
public class NuntiusProducer {
    @Produces
    @Reserve
    @Priority(0)
    @Singleton
    Nuntius nuntius(@Named(NuntiusConfig.SSL_CONTEXT_BEAN) Instance<SSLContext> tls) {
        var config = ConfigProvider.getConfig();
        return NuntiusConfig.connect(
                key -> config.getOptionalValue(key, String.class).orElse(null), tls.isUnsatisfied() ? null : tls.get());
    }

    void close(@Disposes Nuntius client) {
        client.close();
    }
}
