package io.fginc.legio.workflow.yaml;

import io.fginc.legio.dataset.api.Filter;
import io.fginc.legio.workflow.yaml.internal.Column;
import io.fginc.legio.workflow.yaml.internal.Expr;
import io.fginc.legio.workflow.yaml.internal.Type;
import java.io.Serializable;
import java.math.BigDecimal;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Set;

/// Reads a formula written as in SQL, and checks it against the columns of the rows.
///
/// ```
/// montant > 100 and (ville in ('Lyon', 'Lille') or jour >= ${day})
/// ```
///
/// From the loosest to the tightest: `or`, `and`, `not`, then one of `= <> != < <= > >= is null in between like`,
/// `+ -`, `* / %`, and the sign. A column whose name is not made of letters, digits and `_` goes between back
/// quotes. A text goes between quotes, where `''` stands for one quote.
final class Formula {
    /// Keeps the depth of a formula small.
    private static final int MAX_WORDS = 1000;

    private static final Set<String> RESERVED =
            Set.of("and", "or", "not", "is", "null", "in", "between", "like", "true", "false");

    private enum Kind {
        /// A column, or one of [#RESERVED].
        WORD,
        /// A column between back quotes.
        NAME,
        NUMBER,
        TEXT,
        PARAMETER,
        SIGN,
        END
    }

    private record Token(Kind kind, String text) {
        @Override
        public String toString() {
            return kind == Kind.END ? "the end" : "'" + text + "'";
        }
    }

    private final List<Column> columns;
    private final Values values;
    private final List<Token> tokens;
    private int next;

    private Formula(String text, List<Column> columns, Values values) {
        this.columns = columns;
        this.values = values;
        tokens = tokens(text);
        if (tokens.size() > MAX_WORDS) throw refused("it has more than " + MAX_WORDS + " words");
    }

    /// {@return the condition, true, false or unknown for each row}
    /// @throws IllegalArgumentException with what to correct
    static Expr condition(String text, List<Column> columns, Values values) {
        var whole = value(text, columns, values);
        if (whole.type() != Type.BOOLEAN) {
            throw refused("it gives a " + whole.type() + ", not a condition such as montant > 100");
        }
        return whole;
    }

    /// {@return the value for each row, of any type}
    /// @throws IllegalArgumentException with what to correct
    static Expr value(String text, List<Column> columns, Values values) {
        var formula = new Formula(text, columns, values);
        var whole = formula.or();
        if (formula.peek().kind() != Kind.END) throw refused("unexpected " + formula.peek());
        if (whole.type() == null) throw refused("null alone has no type");
        return whole;
    }

    private static IllegalArgumentException refused(String reason) {
        return new IllegalArgumentException(reason);
    }

    // --- words

    private static List<Token> tokens(String text) {
        var tokens = new ArrayList<Token>();
        int i = 0;
        while (i < text.length()) {
            char c = text.charAt(i);
            int from = i;
            if (Character.isWhitespace(c)) {
                i++;
            } else if (Character.isLetter(c) || c == '_') {
                while (i < text.length() && (Character.isLetterOrDigit(text.charAt(i)) || text.charAt(i) == '_')) i++;
                tokens.add(new Token(Kind.WORD, text.substring(from, i)));
            } else if (digit(c) || c == '.' && i + 1 < text.length() && digit(text.charAt(i + 1))) {
                i = number(text, i);
                tokens.add(new Token(Kind.NUMBER, text.substring(from, i)));
            } else if (c == '\'' || c == '`') {
                var inside = new StringBuilder();
                i = quoted(text, i, inside);
                tokens.add(new Token(c == '`' ? Kind.NAME : Kind.TEXT, inside.toString()));
            } else if (text.startsWith("${", i)) {
                int end = text.indexOf('}', i);
                if (end < 0) throw refused("a parameter is not closed by }");
                tokens.add(new Token(Kind.PARAMETER, text.substring(i + 2, end)));
                i = end + 1;
            } else {
                i += text.startsWith("<=", i)
                                || text.startsWith(">=", i)
                                || text.startsWith("<>", i)
                                || text.startsWith("!=", i)
                        ? 2
                        : 1;
                String sign = text.substring(from, i);
                if ("!\"&|;[]{}^~?@#$\\:".contains(sign)) throw refused(unexpected(sign));
                tokens.add(new Token(Kind.SIGN, sign));
            }
        }
        tokens.add(new Token(Kind.END, ""));
        return tokens;
    }

    private static String unexpected(String sign) {
        return "unexpected '" + sign + "'"
                + switch (sign) {
                    case "\"" -> ": put a text between single quotes, and a column between back quotes";
                    case "&" -> ": write 'and'";
                    case "|" -> ": write 'or'";
                    case "!" -> ": write 'not'";
                    default -> "";
                };
    }

    private static boolean digit(char c) {
        return c >= '0' && c <= '9';
    }

    private static int number(String text, int i) {
        while (i < text.length() && (digit(text.charAt(i)) || text.charAt(i) == '.')) i++;
        if (i < text.length() && Character.toLowerCase(text.charAt(i)) == 'e') {
            int digits = i + 1;
            if (digits < text.length() && "+-".indexOf(text.charAt(digits)) >= 0) digits++;
            if (digits < text.length() && digit(text.charAt(digits))) {
                i = digits;
                while (i < text.length() && digit(text.charAt(i))) i++;
            }
        }
        return i;
    }

    /// {@return the index after the closing quote, which is doubled inside}
    private static int quoted(String text, int i, StringBuilder inside) {
        char quote = text.charAt(i++);
        while (i < text.length()) {
            char c = text.charAt(i++);
            if (c != quote) {
                inside.append(c);
            } else if (i < text.length() && text.charAt(i) == quote) {
                inside.append(quote);
                i++;
            } else {
                return i;
            }
        }
        throw refused("a quote " + quote + " is not closed");
    }

    private Token peek() {
        return tokens.get(next);
    }

    private boolean isWord(int index, String word) {
        var token = tokens.get(Math.min(index, tokens.size() - 1));
        return token.kind() == Kind.WORD && token.text().equalsIgnoreCase(word);
    }

    private boolean word(String word) {
        if (!isWord(next, word)) return false;
        next++;
        return true;
    }

    private boolean sign(String sign) {
        if (peek().kind() != Kind.SIGN || !peek().text().equals(sign)) return false;
        next++;
        return true;
    }

    private void expect(boolean found, String expected) {
        if (!found) throw refused("expected " + expected + " before " + peek());
    }

    // --- conditions

    private Expr or() {
        var parts = new ArrayList<>(List.of(and()));
        while (word("or")) parts.add(and());
        return logic(false, parts);
    }

    private Expr and() {
        var parts = new ArrayList<>(List.of(not()));
        while (word("and")) parts.add(not());
        return logic(true, parts);
    }

    private static Expr logic(boolean all, List<Expr> parts) {
        if (parts.size() == 1) return parts.getFirst();
        parts.forEach(part -> requireCondition(part, all ? "and" : "or"));
        return new Expr.Logic(all, parts);
    }

    private static void requireCondition(Expr part, String word) {
        if (part.type() != null && part.type() != Type.BOOLEAN) {
            throw refused("'" + word + "' joins conditions, not a " + part.type());
        }
    }

    private Expr not() {
        if (!word("not")) return predicate();
        var part = not();
        requireCondition(part, "not");
        return new Expr.Not(part);
    }

    private Expr predicate() {
        var left = sum();
        for (var op : Filter.Op.values()) {
            if (sign(op.symbol()) || op == Filter.Op.NE && sign("!=")) return compared(op, left, sum());
        }
        if (word("is")) {
            boolean negative = word("not");
            expect(word("null"), "null");
            return negated(negative, new Expr.IsNull(left));
        }
        boolean negative = isWord(next, "not") && isPredicate(next + 1) && word("not");
        if (word("in")) {
            expect(sign("("), "(");
            var choices = new ArrayList<Expr>();
            do choices.add(compared(Filter.Op.EQ, left, sum()));
            while (sign(","));
            expect(sign(")"), ")");
            return negated(negative, logic(false, choices));
        }
        if (word("between")) {
            var low = compared(Filter.Op.GE, left, sum());
            expect(word("and"), "and");
            return negated(negative, logic(true, List.of(low, compared(Filter.Op.LE, left, sum()))));
        }
        if (word("like")) {
            var pattern = sum();
            if (left.type() != Type.STRING || pattern.type() != Type.STRING) {
                throw refused("'like' compares two texts, not a " + left.type() + " and a " + pattern.type());
            }
            return negated(negative, new Expr.Like(left, pattern));
        }
        return left;
    }

    private boolean isPredicate(int index) {
        return isWord(index, "in") || isWord(index, "between") || isWord(index, "like");
    }

    private static Expr negated(boolean negative, Expr part) {
        return negative ? new Expr.Not(part) : part;
    }

    private static Expr compared(Filter.Op op, Expr left, Expr right) {
        if (left.type() == null || right.type() == null) {
            throw refused("a comparison with null is never true: write 'is null' or 'is not null'");
        }
        left = dated(left, right);
        right = dated(right, left);
        boolean comparable = left.type() == right.type()
                || left.type().numeric() && right.type().numeric();
        if (!comparable) throw refused("cannot compare a " + left.type() + " with a " + right.type());
        return new Expr.Compared(op, left, right);
    }

    /// A text written in the formula is a date when it is compared with one.
    private static Expr dated(Expr part, Expr other) {
        if (other.type() != Type.DATE || !(part instanceof Expr.Constant(var type, var value)) || type != Type.STRING) {
            return part;
        }
        try {
            return new Expr.Constant(Type.DATE, LocalDate.parse((String) value));
        } catch (RuntimeException wrong) {
            throw refused("'" + value + "' is not a date such as 2026-12-31");
        }
    }

    // --- values

    private Expr sum() {
        var left = product();
        while (true) {
            if (sign("+")) left = arithmetic('+', left, product());
            else if (sign("-")) left = arithmetic('-', left, product());
            else return left;
        }
    }

    private Expr product() {
        var left = signed();
        while (true) {
            if (sign("*")) left = arithmetic('*', left, signed());
            else if (sign("/")) left = arithmetic('/', left, signed());
            else if (sign("%")) left = arithmetic('%', left, signed());
            else return left;
        }
    }

    private Expr signed() {
        if (sign("+")) return signed();
        if (!sign("-")) return single();
        if (peek().kind() == Kind.NUMBER) return number("-" + tokens.get(next++).text());
        return arithmetic('-', new Expr.Constant(Type.LONG, 0L), signed());
    }

    private static Expr arithmetic(char op, Expr left, Expr right) {
        var a = left.type();
        var b = right.type();
        if (a == null || b == null || !a.numeric() || !b.numeric()) {
            throw refused("'" + op + "' takes two numbers, not a " + (a == null ? "null" : a) + " and a "
                    + (b == null ? "null" : b));
        }
        Type type;
        if (a == Type.DOUBLE || b == Type.DOUBLE) type = Type.DOUBLE;
        else if (a == Type.DECIMAL || b == Type.DECIMAL) type = Type.DECIMAL;
        else type = op == '/' ? Type.DOUBLE : Type.LONG;
        return new Expr.Arithmetic(op, left, right, type);
    }

    private Expr single() {
        var token = tokens.get(next);
        if (sign("(")) {
            var inside = or();
            expect(sign(")"), ")");
            return inside;
        }
        next = Math.min(next + 1, tokens.size() - 1);
        return switch (token.kind()) {
            case NUMBER -> number(token.text());
            case TEXT -> new Expr.Constant(Type.STRING, token.text());
            case PARAMETER -> values.get(token.text());
            case NAME -> column(token.text());
            case WORD -> named(token);
            case SIGN, END -> throw refused("expected a value instead of " + token);
        };
    }

    private Expr named(Token token) {
        String lower = token.text().toLowerCase(Locale.ROOT);
        if (!RESERVED.contains(lower)) {
            if (sign("(")) throw refused("unknown function '" + token.text() + "': none is available yet");
            return column(token.text());
        }
        return switch (lower) {
            case "true" -> new Expr.Constant(Type.BOOLEAN, true);
            case "false" -> new Expr.Constant(Type.BOOLEAN, false);
            case "null" -> new Expr.Constant(null, null);
            default -> throw refused("expected a value instead of " + token);
        };
    }

    private Expr column(String name) {
        for (int i = 0; i < columns.size(); i++) {
            if (columns.get(i).name().equals(name)) {
                return new Expr.Field(i, name, columns.get(i).type());
            }
        }
        throw refused("unknown column '" + name + "'"
                + Words.expected(name, columns.stream().map(Column::name).toList()));
    }

    /// `12` is a long, `12.5` a decimal and `1e3` a double.
    private static Expr number(String text) {
        try {
            Serializable value;
            if (text.toLowerCase(Locale.ROOT).contains("e")) value = Double.valueOf(text);
            else if (text.contains(".")) value = new BigDecimal(text);
            else value = Long.valueOf(text);
            return new Expr.Constant(
                    switch (value) {
                        case Double real -> Type.DOUBLE;
                        case BigDecimal exact -> Type.DECIMAL;
                        default -> Type.LONG;
                    },
                    value);
        } catch (NumberFormatException wrong) {
            throw refused("'" + text + "' is not a number");
        }
    }
}
