package io.fginc.legio.jdbc.server.internal;

/** Actor names that do not identify a configured HTTP client or JDBC reader. */
public final class AccountNames {
    private AccountNames() {}

    public static boolean reserved(String name) {
        return switch (name) {
            case "unauthenticated", "anonymous", "audit" -> true;
            default -> false;
        };
    }
}
