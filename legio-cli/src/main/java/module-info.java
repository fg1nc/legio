/** Shared console commands, terminal editor and HTTP launcher. */
@SuppressWarnings({"requires-automatic", "requires-transitive-automatic"})
module io.fginc.legio.cli {
    requires com.google.gson;
    requires transitive io.fginc.legio.operations;
    requires io.fginc.legio.nuntius;
    requires info.picocli;
    requires java.net.http;
    requires transitive org.jline;

    exports io.fginc.legio.cli;
}
