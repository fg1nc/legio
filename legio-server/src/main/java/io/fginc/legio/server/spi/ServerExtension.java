package io.fginc.legio.server.spi;

import io.fginc.legio.LegioNode;
import io.fginc.legio.spi.ServiceDirectory.Capability;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.function.BiConsumer;

/**
 * A module added to {@code legio-server} from outside its distribution: another way to sign in, a
 * destination for the administration audit, or member services. {@code LEGIO_EXTENSIONS} names the
 * ones to start; a jar that is only present does nothing.
 *
 * <p>An extension runs in the server's process with all its rights: install only code you trust.
 *
 * <p>An extension that is missing, incompatible or fails to start never stops the member, which keeps
 * its data and its work. The HTTP API then refuses every caller without a token of the server, so
 * that a lost sign-in cannot open it.
 *
 * <p>Calls come in this order: {@link Provider#start}, {@link #services}, {@link #joined},
 * {@link #signIn}, {@link #audit}, {@link #operationAudit} and {@link #executionAudit} once each, then {@link #close}.
 */
public interface ServerExtension extends AutoCloseable {

    /** The version of these contracts. It changes when an extension must be adapted. */
    int CONTRACT = 1;

    /**
     * The member services to enable, each with its {@link io.fginc.legio.spi.MemberService} in the
     * extension's jars. When the member cannot start with them, it starts without this extension.
     */
    default List<Capability> services() {
        return List.of();
    }

    /** The member runs, and the HTTP API is not open yet. An exception stops this extension only. */
    default void joined(LegioNode node) {}

    /** Recognizes callers that the server's own tokens do not. Empty when the extension has no sign-in. */
    default Optional<SignIn> signIn() {
        return Optional.empty();
    }

    /** Receives the administration changes. Empty when the extension does not audit. */
    default Optional<AuditSink> audit() {
        return Optional.empty();
    }

    /**
     * Optional high-volume data and compute requests, over HTTP or JDBC. Separate from administration so existing
     * extensions receive no extra traffic. The outcome describes the response, not completion of
     * remote work. No resource names, keys, payloads, job IDs, query parameters or SQL texts are passed. Only
     * {@link AuditSink#recordWithTargets} also gives the names of the SQL tables.
     */
    default Optional<AuditSink> operationAudit() {
        return Optional.empty();
    }

    /**
     * Optional observations of finite jobs on members with the compute service. The UUID identifies an
     * execution across members and retries, independently of its caller-supplied name. The action is
     * {@code compute.execution}; the result is {@code submitted}, {@code succeeded}, {@code failed},
     * {@code cancelled} or {@code unknown}. These are not HTTP responses. The actor is {@code cluster},
     * the source is empty and the status is zero.
     *
     * <p>Callbacks may be concurrent. Return promptly. Observations from different members can repeat,
     * arrive out of order or be missing when a member fails. No task input, output or error is passed.
     */
    default Optional<BiConsumer<AdminAction, UUID>> executionAudit() {
        return Optional.empty();
    }

    /**
     * Releases everything, within a few seconds: the process waits for it. Called once, after the HTTP
     * API and the member have stopped, or as soon as the extension fails.
     */
    @Override
    default void close() {}

    /** Found with {@link java.util.ServiceLoader}. Its constructor must have no side effects. */
    interface Provider {

        /** What {@link #name} accepts. */
        String NAME = "[a-z][a-z0-9-]{0,31}";

        /** The name to write in {@code LEGIO_EXTENSIONS}, unique among the installed extensions. */
        String name();

        /**
         * The contracts this extension was compiled with: always {@code return ServerExtension.CONTRACT;}.
         * The compiler copies the value, so an old jar keeps announcing its own version.
         */
        int contract();

        /**
         * Starts before the member, within a few seconds: the server waits for it.
         *
         * @param environment the server's variables, options applied
         * @throws IllegalArgumentException for a wrong setting; the message never holds a secret
         */
        ServerExtension start(Map<String, String> environment);
    }
}
