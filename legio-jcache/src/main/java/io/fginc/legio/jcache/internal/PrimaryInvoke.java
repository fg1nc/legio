package io.fginc.legio.jcache.internal;

import io.fginc.legio.EntryProcessor;
import io.fginc.legio.jcache.CachedValue;
import javax.cache.CacheException;
import javax.cache.processor.EntryProcessorException;

/**
 * Runs a JCache entry processor on the primary of its key, under the lock of the key's partition:
 * the read, the processor and the write are one atomic step. Used when the cache has no cache
 * writer and a standard expiry policy, and the processor and its arguments are serializable.
 *
 * @param processor      the application's processor
 * @param arguments      its arguments
 * @param rule           the expiry policy's durations
 * @param version        the version of the value it writes, if it writes one
 * @param readThrough    whether reading an absent value goes through the cache loader
 * @param preloaded      whether {@code preloadedValue} is what the loader gave
 * @param preloadedValue the loaded value ({@code null}: the loader had none)
 * @param <K>            key type
 * @param <V>            value type
 */
public record PrimaryInvoke<K, V>(
        javax.cache.processor.EntryProcessor<K, V, ?> processor,
        Object[] arguments,
        ExpiryRule rule,
        long version,
        boolean readThrough,
        boolean preloaded,
        V preloadedValue)
        implements EntryProcessor<K, CachedValue<V>, InvokeResult> {

    private static final long serialVersionUID = 1L;

    /** Thrown inside the processor to stop it when it reads a value to load. */
    private static final class NeedLoad extends RuntimeException {
        private static final long serialVersionUID = 1L;

        NeedLoad() {
            super(null, null, false, false);
        }
    }

    @Override
    public InvokeResult process(Entry<K, CachedValue<V>> entry) {
        long now = System.currentTimeMillis();
        CachedValue<V> current = entry.value();
        boolean hit = current != null && current.liveAt(now);
        EntryState<K, V> state = new EntryState<>(
                entry.key(),
                hit ? current.value() : null,
                !readThrough
                        ? null
                        : key -> {
                            if (!preloaded) throw new NeedLoad();
                            return preloadedValue;
                        });
        Object result;
        try {
            result = processor.process(state, arguments);
        } catch (NeedLoad load) {
            return new InvokeResult(null, true, hit, 0, 0, 0, null);
        } catch (CacheException e) {
            return failed(hit, e);
        } catch (Throwable e) {
            return failed(hit, new EntryProcessorException(e));
        }
        long removed = 0;
        long written = 0;
        switch (state.operation()) {
            case NONE -> {}
            case ACCESS -> {
                if (rule.access() != ExpiryRule.UNCHANGED) {
                    long at = ExpiryRule.at(rule.access(), now);
                    entry.setValue(current.withExpiresAt(at), ExpiryRule.ttl(at, now));
                }
            }
            case CREATE, LOAD -> {
                long at = ExpiryRule.at(rule.creation(), now);
                if (at > now) {
                    entry.setValue(new CachedValue<>(state.value(), at, version, now), ExpiryRule.ttl(at, now));
                    written = version;
                }
            }
            case UPDATE -> {
                long at = ExpiryRule.after(rule.update(), now, current.expiresAt());
                entry.setValue(new CachedValue<>(state.value(), at, version, now), ExpiryRule.ttl(at, now));
                written = version;
            }
            case REMOVE -> {
                if (hit) {
                    entry.remove();
                    removed = current.version();
                }
            }
        }
        return new InvokeResult(result, false, hit, state.operation().ordinal(), removed, written, null);
    }

    private static InvokeResult failed(boolean hit, Throwable failure) {
        return new InvokeResult(null, false, hit, 0, 0, 0, Failure.of(failure));
    }
}
