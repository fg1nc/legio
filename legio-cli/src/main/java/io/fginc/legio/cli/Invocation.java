package io.fginc.legio.cli;

import java.net.URI;

/**
 * A parsed command line: the command and where to send it.
 *
 * @param server base URL of a legio-server HTTP API, such as {@code http://localhost:8080}
 * @param token  bearer token, or null to send none
 */
record Invocation(Command command, URI server, String token) {}
