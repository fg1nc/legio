package io.fginc.legio.server;

import com.sun.net.httpserver.Authenticator;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpsExchange;
import io.fginc.legio.ClusterJobs;
import io.fginc.legio.LegioNode;
import io.fginc.legio.server.spi.Access;
import io.fginc.legio.server.spi.AdminAction;
import io.fginc.legio.server.spi.AuditSink;
import io.fginc.legio.server.spi.ServerExtension;
import io.fginc.legio.server.spi.ServerExtension.Provider;
import io.fginc.legio.server.spi.SignIn;
import io.fginc.legio.spi.ServiceDirectory.Capability;
import java.net.InetAddress;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.IdentityHashMap;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.ServiceConfigurationError;
import java.util.ServiceLoader;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.function.BiConsumer;
import java.util.function.Supplier;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * The extensions that {@code LEGIO_EXTENSIONS} names, in that order. One that fails is closed and
 * forgotten, the others and the member go on, and {@link #protect} keeps the HTTP API closed to callers
 * without a token.
 */
final class Extensions implements AutoCloseable {
    static final String VARIABLE = "LEGIO_EXTENSIONS";

    private static final Logger log = LoggerFactory.getLogger(Extensions.class);

    private final Map<String, ServerExtension> running = new LinkedHashMap<>();
    private final Map<String, List<Capability>> services = new LinkedHashMap<>();
    private final Map<String, SignIn> signIns = new LinkedHashMap<>();
    private final Map<String, AuditSink> operations = new LinkedHashMap<>();
    private final Map<String, AuditSink> audits = new LinkedHashMap<>();
    private AutoCloseable executionSubscription;
    private boolean incomplete;

    private Extensions() {}

    /** Without the variable, no provider is even looked for. */
    static Extensions start(Map<String, String> env) {
        return start(
                env,
                () -> ServiceLoader.load(Provider.class).stream()
                        .map(p -> (Supplier<Provider>) p)
                        .iterator());
    }

    /** @throws IllegalArgumentException when the variable is malformed, unlike an extension that fails */
    static Extensions start(Map<String, String> env, Iterable<Supplier<Provider>> installed) {
        var extensions = new Extensions();
        List<String> names = names(env.get(VARIABLE));
        if (names.isEmpty()) return extensions;
        Map<String, List<Provider>> found = find(installed);
        for (String name : names) {
            List<Provider> matches = found.getOrDefault(name, List.of());
            if (matches.size() != 1) {
                extensions.failed(name, matches.isEmpty() ? "not installed" : "installed more than once", null);
                continue;
            }
            try {
                Provider provider = matches.getFirst();
                int contract = provider.contract();
                if (contract != ServerExtension.CONTRACT) {
                    extensions.failed(
                            name,
                            "made for the contracts " + contract + ", this server offers " + ServerExtension.CONTRACT,
                            null);
                    continue;
                }
                ServerExtension extension = Objects.requireNonNull(provider.start(env), "no extension");
                extensions.running.put(name, extension);
                extensions.services.put(name, List.copyOf(extension.services()));
            } catch (RuntimeException | LinkageError e) {
                extensions.failed(name, "cannot start", e);
            }
        }
        return extensions;
    }

    private static List<String> names(String setting) {
        if (setting == null || setting.isBlank()) return List.of();
        List<String> names =
                Arrays.stream(setting.split(",", -1)).map(String::strip).toList();
        for (String name : names) {
            // "trusted" already prefixes the administrators that a managed member recognizes.
            if (!name.matches(Provider.NAME) || name.equals("trusted")) {
                throw new IllegalArgumentException(VARIABLE + ": invalid extension name '" + name + "'");
            }
        }
        if (new HashSet<>(names).size() != names.size()) {
            throw new IllegalArgumentException(VARIABLE + ": the same extension is named twice");
        }
        return names;
    }

    /** A jar that cannot be read hides no other one, as far as the service loader can go on. */
    private static Map<String, List<Provider>> find(Iterable<Supplier<Provider>> installed) {
        Map<String, List<Provider>> found = new LinkedHashMap<>();
        try {
            Iterator<Supplier<Provider>> providers = installed.iterator();
            while (providers.hasNext()) {
                var next = providers.next();
                try {
                    Provider provider = next.get();
                    found.computeIfAbsent(provider.name(), ignored -> new ArrayList<>())
                            .add(provider);
                } catch (ServiceConfigurationError | LinkageError | RuntimeException e) {
                    log.error("An installed extension cannot be read", e);
                }
            }
        } catch (ServiceConfigurationError | LinkageError e) {
            log.error("The installed extensions cannot all be listed", e);
        }
        return found;
    }

    /** The member services to enable. */
    List<Capability> services() {
        return services.values().stream().flatMap(List::stream).toList();
    }

    /** The member did not start with these services: gives up the extensions that brought them. */
    void withoutServices(Throwable reason) {
        for (String name : List.copyOf(services.keySet())) {
            if (!services.get(name).isEmpty()) failed(name, "the member cannot start with its services", reason);
        }
    }

    void joined(LegioNode node) {
        Map<String, BiConsumer<AdminAction, UUID>> executions = new LinkedHashMap<>();
        for (var entry : List.copyOf(running.entrySet())) {
            String name = entry.getKey();
            ServerExtension extension = entry.getValue();
            try {
                extension.joined(node);
                Optional<SignIn> signIn = extension.signIn();
                Optional<AuditSink> audit = extension.audit();
                Optional<AuditSink> operationAudit = extension.operationAudit();
                var executionAudit = extension.executionAudit();
                executionAudit.ifPresent(sink -> executions.put(name, sink));
                operationAudit.ifPresent(a -> operations.put(name, a));
                signIn.ifPresent(s -> signIns.put(name, s));
                audit.ifPresent(a -> audits.put(name, a));
                log.info(
                        "Extension {} started{}{}{}{}",
                        name,
                        signIn.isPresent() ? ", signs callers in" : "",
                        audit.isPresent() ? ", audits" : "",
                        operationAudit.isPresent() ? ", audits operations" : "",
                        executionAudit.isPresent() ? ", requests execution events" : "");
            } catch (RuntimeException | LinkageError e) {
                failed(name, "cannot start", e);
            }
        }
        if (!executions.isEmpty()) {
            node.service(ClusterJobs.class).ifPresent(jobs -> {
                try {
                    executionSubscription = jobs.onExecution(new ExecutionAudit(node, executions));
                } catch (RuntimeException | LinkageError e) {
                    log.warn(
                            "Cannot subscribe to execution events: {}",
                            e.getClass().getName());
                }
            });
        }
    }

    /** The server's own protection, completed by the extensions. Its tokens always come first. */
    HttpSecurity protect(HttpSecurity own) {
        Authenticator authenticator = own.authenticator();
        if (incomplete || !signIns.isEmpty()) authenticator = new Entrance(own.authenticator(), ordered(signIns));
        if (incomplete && own.authenticator() == null) {
            log.error("HTTP API closed to callers without a token: fix {}, or set LEGIO_HTTP_TOKEN", VARIABLE);
        }
        Map<String, AuditSink> sinks = ordered(audits);
        Map<String, AuditSink> requests = ordered(operations);
        var failures = new LinkedHashMap<String, AuditFailures>();
        sinks.keySet().forEach(name -> failures.put(name, new AuditFailures(name)));
        requests.keySet().forEach(name -> failures.computeIfAbsent(name, AuditFailures::new));
        Optional<AuditSink> extra = requests.isEmpty() ? Optional.empty() : Optional.of(new Sinks(requests, failures));
        return new HttpSecurity(
                own.tls(), authenticator, own.allowedHosts(), new Sinks(sinks, failures), extra, own.logOperations());
    }

    /** Whether an extension recognizes callers. */
    boolean signsIn() {
        return !signIns.isEmpty();
    }

    /**
     * For the JDBC service, which has its own accounts: the sign-ins alone, slowed down after failures like those of
     * the HTTP API. Empty when {@link #protect} adds none either.
     */
    Optional<Authenticator> jdbcSignIn() {
        return incomplete || signsIn()
                ? Optional.of(new SignInLimit(new Entrance(null, ordered(signIns))))
                : Optional.empty();
    }

    private static <T> Map<String, T> ordered(Map<String, T> map) {
        return Collections.unmodifiableMap(new LinkedHashMap<>(map));
    }

    /** One that fails hides nothing from the others, nor from the caller. */
    private record Sinks(Map<String, AuditSink> byExtension, Map<String, AuditFailures> failures) implements AuditSink {
        @Override
        public void record(AdminAction action) {
            recordWithTargets(action, List.of());
        }

        @Override
        public void recordWithTargets(AdminAction action, List<String> targets) {
            byExtension.forEach((name, sink) -> {
                try {
                    sink.recordWithTargets(action, targets);
                } catch (RuntimeException | LinkageError e) {
                    failures.get(name).missed(sink, action, e, System.nanoTime());
                    return;
                }
                failures.get(name).recorded(sink);
            });
        }
    }

    /** One incident per extension. A working operations sink cannot clear a failing administration sink. */
    static final class AuditFailures {
        private final String name;
        private final Set<AuditSink> failing = Collections.newSetFromMap(new IdentityHashMap<>());
        private long lost;
        private long reported;

        AuditFailures(String name) {
            this.name = name;
        }

        synchronized void missed(AuditSink sink, AdminAction action, Throwable cause, long now) {
            failing.add(sink);
            if (++lost == 1) {
                reported = now;
                log.error("Extension {} did not record {} by {}", name, action.action(), action.actor(), cause);
            } else if (now - reported >= TimeUnit.MINUTES.toNanos(1)) {
                reported = now;
                log.error("Extension {} has missed {} audit entries since the first failure", name, lost);
            }
        }

        synchronized void recorded(AuditSink sink) {
            if (failing.remove(sink) && failing.isEmpty()) {
                log.info("Extension {} records again after missing {} audit entries", name, lost);
                lost = 0;
            }
        }
    }

    private void failed(String name, String reason, Throwable cause) {
        incomplete = true;
        services.remove(name);
        ServerExtension extension = running.remove(name);
        log.error("Extension {} left out: {}", name, reason, cause);
        if (extension != null) close(name, extension);
    }

    @Override
    public void close() {
        if (executionSubscription != null) {
            try {
                executionSubscription.close();
            } catch (Exception | LinkageError e) {
                log.warn(
                        "Cannot unsubscribe from execution events: {}",
                        e.getClass().getName());
            }
            executionSubscription = null;
        }
        running.forEach(Extensions::close);
        running.clear();
    }

    private static void close(String name, ServerExtension extension) {
        try {
            extension.close();
        } catch (RuntimeException | LinkageError e) {
            log.warn("Extension {} did not close", name, e);
        }
    }

    /** The server's tokens, then each sign-in. Without any of them, refuses everyone. */
    private static final class Entrance extends Authenticator {
        private final Authenticator tokens;
        private final Map<String, SignIn> signIns;

        Entrance(Authenticator tokens, Map<String, SignIn> signIns) {
            this.tokens = tokens;
            this.signIns = signIns;
        }

        @Override
        public Result authenticate(HttpExchange exchange) {
            if (tokens != null && tokens.authenticate(exchange) instanceof Success known) return known;
            var request = new ExchangeRequest(exchange);
            for (var entry : signIns.entrySet()) {
                try {
                    Optional<Access> access = entry.getValue().signIn(request);
                    if (access.isPresent()) {
                        var identity = MapAccess.of(entry.getKey(), access.get());
                        exchange.getResponseHeaders().remove("WWW-Authenticate");
                        return new Success(identity);
                    }
                } catch (RuntimeException | LinkageError e) {
                    // The exception may quote the credential.
                    log.warn(
                            "Sign-in of extension {} failed: {}",
                            entry.getKey(),
                            e.getClass().getName());
                }
            }
            exchange.getResponseHeaders().set("WWW-Authenticate", BearerTokenAuthenticator.CHALLENGE);
            return new Failure(401);
        }
    }

    private record ExchangeRequest(HttpExchange exchange) implements SignIn.Request {
        @Override
        public Optional<String> header(String name) {
            if (name.equalsIgnoreCase("Cookie")) return Optional.empty();
            List<String> values = exchange.getRequestHeaders().get(name);
            return values == null || values.size() != 1 ? Optional.empty() : Optional.of(values.getFirst());
        }

        @Override
        public InetAddress source() {
            return exchange.getRemoteAddress().getAddress();
        }

        @Override
        public boolean secure() {
            return exchange instanceof HttpsExchange;
        }
    }
}
