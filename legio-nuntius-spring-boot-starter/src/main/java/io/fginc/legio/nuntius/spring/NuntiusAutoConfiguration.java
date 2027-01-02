package io.fginc.legio.nuntius.spring;

import io.fginc.legio.api.Legio;
import io.fginc.legio.nuntius.Nuntius;
import io.fginc.legio.nuntius.NuntiusConfig;
import java.util.Optional;
import javax.net.ssl.SSLContext;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.core.env.Environment;

/** An application-scoped HTTP client, enabled by legio.client.servers. */
@AutoConfiguration
@ConditionalOnProperty(name = NuntiusConfig.SERVERS)
public class NuntiusAutoConfiguration {
    public NuntiusAutoConfiguration() {}

    @Bean(destroyMethod = "close")
    @ConditionalOnMissingBean(Legio.class)
    Nuntius nuntius(Environment environment, @Qualifier(NuntiusConfig.SSL_CONTEXT_BEAN) Optional<SSLContext> tls) {
        return NuntiusConfig.connect(environment::getProperty, tls.orElse(null));
    }
}
