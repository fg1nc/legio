package io.fginc.legio.reports.spi;

import java.util.regex.Pattern;

/** Common policy for operator snapshots, local history and exported logs. */
public final class LogText {
    private static final Pattern CREDENTIAL = Pattern.compile(
            "(?i)((?:password|passwd|secret|token|api[_-]?key|authorization|cookie|otlp_headers)[\\w.-]{0,32}[\"']?\\s*[:=]\\s*|\\b(?:bearer|basic)\\s+)[^\\r\\n]*");
    private static final Pattern USER_INFO = Pattern.compile("(://)[^/@\\s]+@");

    private LogText() {}

    public static String redact(String text) {
        if (text == null) return "";
        return USER_INFO
                .matcher(CREDENTIAL.matcher(text).replaceAll("$1[redacted]"))
                .replaceAll("$1[redacted]@");
    }

    public static String domain(String logger) {
        if (!logger.startsWith("io.fginc.legio.")) return "external";
        String name = logger.substring("io.fginc.legio.".length());
        if (name.startsWith("internal.")) name = name.substring("internal.".length());
        int dot = name.indexOf('.');
        return dot < 0 || dot > 64 ? "node" : name.substring(0, dot);
    }
}
