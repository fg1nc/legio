package io.fginc.legio.spring.boot.cache;

import io.fginc.legio.LegioNode;
import io.fginc.legio.spring.boot.LegioAutoConfiguration;
import io.micrometer.core.instrument.Tag;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnBooleanProperty;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.cache.metrics.CacheMetricsRegistrar;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.cache.CacheManager;
import org.springframework.cache.interceptor.CacheAspectSupport;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/**
 * Declares a {@link LegioCacheManager} when the application enables caching ({@code @EnableCaching})
 * and declares no {@link CacheManager} of its own. {@code legio.cache.enabled=false} turns it off.
 * With Spring Boot's cache module and Micrometer, the caches report their hits, misses, puts and
 * evictions as {@code cache.*} meters.
 */
@AutoConfiguration(
        after = LegioAutoConfiguration.class,
        beforeName = "org.springframework.boot.cache.autoconfigure.CacheAutoConfiguration")
@ConditionalOnBooleanProperty(prefix = "legio.cache", name = "enabled", matchIfMissing = true)
@ConditionalOnBean({LegioNode.class, CacheAspectSupport.class})
@EnableConfigurationProperties(LegioCacheProperties.class)
public class LegioCacheAutoConfiguration {
    public LegioCacheAutoConfiguration() {}

    @Bean
    @ConditionalOnMissingBean(CacheManager.class)
    LegioCacheManager cacheManager(
            LegioNode legio, LegioCacheProperties properties, ObjectProvider<LegioCacheManager.Listener> listeners) {
        return new LegioCacheManager(
                legio, properties, cache -> listeners.orderedStream().forEach(l -> l.created(cache)));
    }

    /** Meters of the caches, through Spring Boot's cache metrics. */
    @Configuration(proxyBeanMethods = false)
    @ConditionalOnClass(
            name = {
                "io.micrometer.core.instrument.MeterRegistry",
                "org.springframework.boot.cache.metrics.CacheMeterBinderProvider"
            })
    static class Metrics {
        @Bean
        LegioCacheMeterBinderProvider legioCacheMeterBinderProvider() {
            return new LegioCacheMeterBinderProvider();
        }

        /**
         * Spring Boot binds the caches that exist when it starts; this binds those created later on
         * demand. The tag is the one Boot gives the manager bean {@code cacheManager}.
         */
        @Bean
        LegioCacheManager.Listener legioCacheMetricsListener(ObjectProvider<CacheMetricsRegistrar> registrar) {
            return cache ->
                    registrar.ifAvailable(r -> r.bindCacheToRegistry(cache, Tag.of("cache.manager", "cacheManager")));
        }
    }
}
