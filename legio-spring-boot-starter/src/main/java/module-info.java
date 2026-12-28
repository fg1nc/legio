/** Spring Boot auto-configuration for an embedded Legio node, and Spring caches kept in Legio maps. */
@SuppressWarnings({"requires-automatic", "requires-transitive-automatic"})
module io.fginc.legio.spring.boot {
    requires transitive io.fginc.legio;
    requires transitive spring.boot;
    requires transitive spring.boot.autoconfigure;
    requires transitive spring.context;
    // Cache metrics, when the application has them.
    requires static spring.boot.cache;
    requires static micrometer.core;

    exports io.fginc.legio.spring.boot;
    exports io.fginc.legio.spring.boot.cache;

    opens io.fginc.legio.spring.boot to
            spring.core,
            spring.beans,
            spring.context,
            spring.boot;
    // io.fginc.legio reads back the record a cache stores for null.
    opens io.fginc.legio.spring.boot.cache to
            spring.core,
            spring.beans,
            spring.context,
            spring.boot,
            io.fginc.legio;
}
