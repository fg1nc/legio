package io.fginc.legio.nuntius.spring;

import io.fginc.legio.api.Legio;
import io.fginc.legio.nuntius.Nuntius;
import io.fginc.legio.nuntius.NuntiusConfig;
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
    Nuntius nuntius(Environment environment) {
        return NuntiusConfig.connect(environment::getProperty);
    }
}
