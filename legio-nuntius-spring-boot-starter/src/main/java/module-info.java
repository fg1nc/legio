/** Spring Boot auto-configuration for a remote Legio client. */
@SuppressWarnings({"requires-automatic", "requires-transitive-automatic"})
module io.fginc.legio.nuntius.spring {
    requires transitive io.fginc.legio.nuntius;
    requires transitive spring.boot.autoconfigure;
    requires spring.beans;
    requires spring.context;
    requires spring.core;

    exports io.fginc.legio.nuntius.spring;

    opens io.fginc.legio.nuntius.spring to
            spring.core,
            spring.beans,
            spring.context;
}
