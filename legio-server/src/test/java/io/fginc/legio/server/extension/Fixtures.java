package io.fginc.legio.server.extension;

import io.fginc.legio.server.spi.Access;
import io.fginc.legio.server.spi.AdminAction;
import io.fginc.legio.server.spi.AuditSink;
import io.fginc.legio.server.spi.ServerExtension;
import io.fginc.legio.server.spi.SignIn;
import io.fginc.legio.spi.Clock;
import io.fginc.legio.spi.MemberService;
import io.fginc.legio.spi.ServiceDirectory.Capability;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.Executor;

/** Extensions installed on the test class path, for a real server process. */
public final class Fixtures {
    public static final Capability GREETER = new Capability("test.greeter", 1);
    public static final Capability BROKEN = new Capability("test.broken", 1);

    private Fixtures() {}

    private record Person(String name, boolean operator) implements Access {
        @Override
        public boolean map(String map, boolean write) {
            return map.equals("prices") && !write;
        }
    }

    /** Signs in two people, appends the audit and its own end to the file TEST_AUDIT, and brings a service. */
    public static final class Good implements ServerExtension.Provider {
        @Override
        public String name() {
            return "good";
        }

        @Override
        public int contract() {
            return ServerExtension.CONTRACT;
        }

        @Override
        public ServerExtension start(Map<String, String> environment) {
            Path file = Path.of(environment.get("LEGIO_TEST_AUDIT"));
            return new ServerExtension() {
                @Override
                public List<Capability> services() {
                    return List.of(GREETER);
                }

                @Override
                public Optional<SignIn> signIn() {
                    return Optional.of(request -> request.header("authorization")
                            .filter(value -> value.startsWith("Person "))
                            .map(value -> value.substring(7))
                            .filter(List.of("alice", "root")::contains)
                            .map(name -> new Person(name, name.equals("root"))));
                }

                @Override
                public Optional<AuditSink> audit() {
                    return Optional.of(
                            change -> append(change.actor() + " " + change.action() + " " + change.result() + "\n"));
                }

                @Override
                public void close() {
                    append("closed\n");
                }

                private synchronized void append(String line) {
                    try {
                        Files.writeString(file, line, StandardOpenOption.CREATE, StandardOpenOption.APPEND);
                    } catch (IOException e) {
                        throw new UncheckedIOException(e);
                    }
                }
            };
        }
    }

    /** Signs Basic callers in and appends every operation to the file TEST_AUDIT. Uses nothing newer than 0.10.0. */
    public static final class Directory implements ServerExtension.Provider {
        @Override
        public String name() {
            return "directory";
        }

        @Override
        public int contract() {
            return ServerExtension.CONTRACT;
        }

        @Override
        public ServerExtension start(Map<String, String> environment) {
            Path file = Path.of(environment.get("LEGIO_TEST_AUDIT"));
            return new ServerExtension() {
                @Override
                public Optional<SignIn> signIn() {
                    String alice = "Basic "
                            + Base64.getEncoder()
                                    .encodeToString("alice:alice-password".getBytes(StandardCharsets.UTF_8));
                    return Optional.of(request -> request.header("Authorization")
                            .filter(alice::equals)
                            .map(ignored -> new Access() {
                                @Override
                                public String name() {
                                    return "alice";
                                }

                                @Override
                                public boolean map(String map, boolean write) {
                                    return map.equals("orders");
                                }
                            }));
                }

                @Override
                public Optional<AuditSink> operationAudit() {
                    return Optional.of(action -> append(file, action));
                }

                @Override
                public Optional<AuditSink> audit() {
                    return operationAudit();
                }
            };
        }

        private static synchronized void append(Path file, AdminAction action) {
            String line = action.actor() + " " + action.action() + " " + action.result() + "\n";
            try {
                Files.writeString(file, line, StandardOpenOption.CREATE, StandardOpenOption.APPEND);
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
        }
    }

    /** Its service cannot start, so the member cannot either. */
    public static final class Unstartable implements ServerExtension.Provider {
        @Override
        public String name() {
            return "unstartable";
        }

        @Override
        public int contract() {
            return ServerExtension.CONTRACT;
        }

        @Override
        public ServerExtension start(Map<String, String> environment) {
            return new ServerExtension() {
                @Override
                public List<Capability> services() {
                    return List.of(BROKEN);
                }
            };
        }
    }

    /** A jar built against other libraries: its class does not even load. */
    public static final class Unreadable implements ServerExtension.Provider {
        public Unreadable() {
            throw new NoClassDefFoundError("missing/Library");
        }

        @Override
        public String name() {
            return "unreadable";
        }

        @Override
        public int contract() {
            return ServerExtension.CONTRACT;
        }

        @Override
        public ServerExtension start(Map<String, String> environment) {
            throw new AssertionError();
        }
    }

    public static final class Greeter implements MemberService {
        @Override
        public Capability capability() {
            return GREETER;
        }

        @Override
        public byte[] handle(Request request) {
            return request.payload();
        }
    }

    public static final class Broken implements MemberService {
        @Override
        public Capability capability() {
            return BROKEN;
        }

        @Override
        public void start(Clock clock, Executor executor) {
            throw new IllegalStateException("Start fixture");
        }

        @Override
        public byte[] handle(Request request) {
            throw new AssertionError("Not ready");
        }
    }
}
