package io.fginc.legio.spi;

import java.util.ServiceConfigurationError;
import java.util.ServiceLoader;

/// Require exactly one implementation for an enabled service. Never pick a security
/// provider by incidental class path order or fall back to an unprotected mode.
final class Providers {
    private Providers() {}

    static <T> T require(Class<T> service, String module) {
        try {
            var providers = ServiceLoader.load(service, service.getClassLoader()).stream()
                    .iterator();
            if (!providers.hasNext())
                throw new IllegalStateException("Missing " + service.getSimpleName() + ": add " + module);
            var first = providers.next();
            if (providers.hasNext()) throw new IllegalStateException("Multiple providers for " + service.getName());
            return first.get();
        } catch (ServiceConfigurationError | LinkageError failure) {
            throw new IllegalStateException("Cannot load " + service.getName() + " from " + module, failure);
        }
    }
}
