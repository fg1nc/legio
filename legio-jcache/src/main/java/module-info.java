/**
 * A JCache (JSR-107, {@code javax.cache}) provider whose caches are Legio maps, shared by every
 * member of the cluster; see {@code io.fginc.legio.jcache.LegioCachingProvider}.
 */
@SuppressWarnings({"requires-automatic", "requires-transitive-automatic"}) // cache-api, by its jar's name
module io.fginc.legio.jcache {
    requires transitive io.fginc.legio;
    requires transitive cache.api;
    requires java.management;
    requires org.slf4j;

    exports io.fginc.legio.jcache;
    // The entry processors that run on the primary of a key, and what they send back.
    exports io.fginc.legio.jcache.internal to
            io.fginc.legio;

    provides javax.cache.spi.CachingProvider with
            io.fginc.legio.jcache.LegioCachingProvider;
}
