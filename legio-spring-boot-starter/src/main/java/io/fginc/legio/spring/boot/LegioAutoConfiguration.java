package io.fginc.legio.spring.boot;

import io.fginc.legio.LegioNode;
import io.fginc.legio.spring.boot.cache.LegioCacheProperties;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnBooleanProperty;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;

/**
 * Starts a node owned by the application context unless the application supplies its own. When the
 * Spring cache is on, the node starts with the map settings of the caches ({@link LegioCacheProperties}).
 */
@AutoConfiguration
@ConditionalOnBooleanProperty(prefix = "legio", name = "enabled", matchIfMissing = true)
@ConditionalOnMissingBean(LegioNode.class)
@EnableConfigurationProperties(LegioProperties.class)
public class LegioAutoConfiguration {
    /** Creates the Spring Boot configuration that supplies a Legio member bean. */
    public LegioAutoConfiguration() {}

    @Bean(destroyMethod = "close")
    LegioNode legio(LegioProperties properties, ObjectProvider<LegioCacheProperties> caches) {
        var config = properties.toBuilder();
        caches.ifAvailable(cache -> cache.mapConfigs().forEach(config::map));
        return LegioNode.start(config.build());
    }
}
