package io.fginc.legio.workflow.yaml;

import io.fginc.legio.workflow.yaml.internal.Expr;
import java.io.Serializable;
import java.util.Map;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/// The parameters of a file, with the values of one run.
///
/// @param constants typed value of each parameter, by name
record Values(Map<String, Expr.Constant> constants) {
    private static final Pattern REFERENCE = Pattern.compile("\\$\\{([^}]*)}");

    /// @throws IllegalArgumentException if the file does not declare it
    Expr.Constant get(String name) {
        var constant = constants.get(name);
        if (constant != null) return constant;
        throw new IllegalArgumentException("unknown parameter '" + name + "'"
                + (constants.isEmpty() ? ": declare it under 'parameters'" : Words.expected(name, constants.keySet())));
    }

    /// {@return the text where each `${name}` gives way to its value}
    String in(String text) {
        return REFERENCE
                .matcher(text)
                .replaceAll(found ->
                        Matcher.quoteReplacement(text(get(found.group(1)).value())));
    }

    private static String text(Serializable value) {
        return value instanceof java.math.BigDecimal number ? number.toPlainString() : value.toString();
    }
}
