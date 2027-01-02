package io.fginc.legio.jdbc.server.internal;

/** Actor names of the audit that no configured HTTP client or JDBC reader may take, the operator token included. */
public final class AccountNames {
    private AccountNames() {}

    public static boolean reserved(String name) {
        return switch (name) {
            case "operator", "unauthenticated", "anonymous", "audit" -> true;
            default -> false;
        };
    }
}
