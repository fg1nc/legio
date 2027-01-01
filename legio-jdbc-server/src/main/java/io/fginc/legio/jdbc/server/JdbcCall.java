package io.fginc.legio.jdbc.server;

import io.fginc.legio.jdbc.server.JdbcOperation.Kind;
import io.fginc.legio.jdbc.server.JdbcOperation.Outcome;
import java.util.List;
import java.util.Locale;
import java.util.Set;
import java.util.TreeSet;
import java.util.function.Supplier;
import java.util.regex.Pattern;

/** The request that this thread answers: the rights of its caller, and what it turns out to do. */
final class JdbcCall {
    static final ScopedValue<JdbcCall> CURRENT = ScopedValue.newInstance();

    private static final Pattern VERB = Pattern.compile("\\s*+([a-zA-Z]++)");
    private static final Pattern LITERAL = Pattern.compile("'(?:[^']++|'')*+'");
    private static final Pattern CITED = Pattern.compile(
            "(?i)\\b(?:from|join|into|update|table)\\s++(\"?)([a-z_][a-z_0-9]{0,127})\\1(?![a-z_0-9.\"-])");

    /** Null for an account of the configuration, whose tables never change. */
    final JdbcRights rights;

    private final Set<String> tables = new TreeSet<>();
    private Kind kind;
    private String text;
    private boolean silent;
    private boolean partial;

    JdbcCall(JdbcRights rights) {
        this.rights = rights;
    }

    /** Outside a request, as in a test of the gateway alone, notes are lost. */
    static JdbcCall current() {
        return CURRENT.isBound() ? CURRENT.get() : new JdbcCall(null);
    }

    void does(Kind what) {
        kind = what;
    }

    void does(Kind what, Set<String> on) {
        kind = what;
        tables.addAll(on);
    }

    /** A statement whose text is not checked yet: its first word tells what was meant if it is refused. */
    void says(String sql) {
        cites(sql);
        var verb = VERB.matcher(sql);
        kind = !verb.lookingAt()
                ? Kind.UNKNOWN
                : switch (verb.group(1).toLowerCase(Locale.ROOT)) {
                    case "select", "with", "values" -> Kind.READ;
                    case "insert", "upsert", "update", "delete", "merge" -> Kind.WRITE;
                    case "create" -> Kind.CREATE;
                    case "alter" -> Kind.ALTER;
                    case "drop" -> Kind.DROP;
                    case "truncate" -> Kind.TRUNCATE;
                    default -> Kind.UNKNOWN;
                };
    }

    /** The text to look for tables in if it is refused. */
    void cites(String sql) {
        text = sql;
    }

    /** Touches no data: a statement only prepared, a connection test, a page that nobody waits for any more. */
    void touchesNothing() {
        silent = true;
    }

    /** Some changes of this request are already made. */
    void changedSome() {
        partial = true;
    }

    /** Whether there is something to report. Housekeeping, such as closing a statement, counts only when refused. */
    boolean reported(boolean succeeded) {
        return !silent && (!succeeded || kind != null);
    }

    Kind kind() {
        return kind == null ? Kind.UNKNOWN : kind;
    }

    List<String> tables() {
        return List.copyOf(tables);
    }

    /** The tables found before the failure, and the declared ones that the text cites. Never any other word of it. */
    List<String> tables(Supplier<Set<String>> declared) {
        if (text == null) return tables();
        var cited = new TreeSet<String>(String.CASE_INSENSITIVE_ORDER);
        var names = CITED.matcher(LITERAL.matcher(text).replaceAll("''"));
        while (names.find()) cited.add(names.group(2));
        var found = new TreeSet<>(tables);
        if (!cited.isEmpty()) declared.get().stream().filter(cited::contains).forEach(found::add);
        return List.copyOf(found);
    }

    Outcome failure(String state) {
        if (partial || state == null || state.length() != 5) return Outcome.ERROR;
        return switch (state.substring(0, 2)) {
            case "07", "08", "0A", "22", "23", "25", "42", "53", "54" -> Outcome.REFUSED;
            // 40001 is a conflict found before any change. 40003 leaves the outcome unknown.
            case "40" -> state.equals("40001") ? Outcome.REFUSED : Outcome.ERROR;
            default -> Outcome.ERROR;
        };
    }
}
