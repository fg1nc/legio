package io.fginc.legio.console;

import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.UnknownHostException;
import java.util.List;

/**
 * The launcher's web options: {@code legio-console --ui [--ui-port <port>] [--ui-bind <address>]
 * [--no-browser] [--data]}. With {@code --ui} the console opens its shell as usual and serves the
 * local page ({@link WebConsole}) next to it.
 *
 * @param port the page's port, 0 for one chosen by the system
 * @param bind the address the page listens on, the loopback one by default
 * @param browser whether to open the page in the default browser
 */
record WebOptions(int port, InetAddress bind, boolean browser) {

    /** The first argument that selects the web console. */
    static final String UI = "--ui";

    static final String USAGE =
            "usage: legio-console --ui [--ui-port <port>] [--ui-bind <address>] [--no-browser] [--data]";

    /**
     * The options when {@code args} starts with {@value #UI}, null otherwise.
     *
     * @throws IllegalArgumentException on an unknown option or a bad value, with the usage
     */
    static WebOptions parse(List<String> args) {
        if (args.isEmpty() || !args.getFirst().equals(UI)) return null;
        int port = 0;
        InetAddress bind = InetAddress.getLoopbackAddress();
        boolean browser = true;
        for (int i = 1; i < args.size(); i++) {
            String arg = args.get(i);
            int eq = arg.indexOf('=');
            String name = eq < 0 ? arg : arg.substring(0, eq);
            switch (name) {
                case "--ui-port", "--ui-bind" -> {
                    String value;
                    if (eq >= 0) {
                        value = arg.substring(eq + 1);
                    } else if (i + 1 < args.size()) {
                        value = args.get(++i);
                    } else {
                        throw new IllegalArgumentException(name + " needs a value; " + USAGE);
                    }
                    if (name.equals("--ui-port")) port = port(value);
                    else bind = address(value);
                }
                case "--no-browser" -> {
                    if (eq >= 0) throw new IllegalArgumentException(name + " takes no value; " + USAGE);
                    browser = false;
                }
                default -> throw new IllegalArgumentException("unknown option " + arg + "; " + USAGE);
            }
        }
        return new WebOptions(port, bind, browser);
    }

    private static int port(String value) {
        try {
            int port = Integer.parseInt(value.strip());
            if (port >= 0 && port <= 65_535) return port;
        } catch (NumberFormatException e) {
            // reported below
        }
        throw new IllegalArgumentException("--ui-port must be a port number from 0 to 65535: " + value);
    }

    private static InetAddress address(String value) {
        try {
            return InetAddress.getByName(value.strip());
        } catch (UnknownHostException e) {
            throw new IllegalArgumentException("--ui-bind: unknown address " + value);
        }
    }

    /** Where the page listens. */
    InetSocketAddress address() {
        return new InetSocketAddress(bind, port);
    }
}
