package io.fginc.legio.reports;

/**
 * A small JSON writer: commas are placed by the writer, strings escaped (RFC 8259).
 *
 * <pre>{@code
 * String json = new Json().object().field("name", "orders").name("ids").array().value(1).value(2).end().end().toString();
 * // {"name":"orders","ids":[1,2]}
 * }</pre>
 *
 * Not thread-safe; one writer per document.
 */
public final class Json {

    public Json() {}

    private final StringBuilder out = new StringBuilder();

    /** Closing brackets of the objects and arrays still open, innermost last. */
    private final StringBuilder open = new StringBuilder();

    /** True when the next value or name follows another one at the same level. */
    private boolean needComma;

    public Json object() {
        separate();
        out.append('{');
        open.append('}');
        needComma = false;
        return this;
    }

    public Json array() {
        separate();
        out.append('[');
        open.append(']');
        needComma = false;
        return this;
    }

    /** Closes the innermost object or array. */
    public Json end() {
        if (open.isEmpty()) {
            throw new IllegalStateException("Nothing to close");
        }
        out.append(open.charAt(open.length() - 1));
        open.setLength(open.length() - 1);
        needComma = true;
        return this;
    }

    /** The name of the next field of the current object. */
    public Json name(String name) {
        separate();
        string(name);
        out.append(':');
        needComma = false;
        return this;
    }

    public Json value(String s) {
        separate();
        if (s == null) {
            out.append("null");
        } else {
            string(s);
        }
        needComma = true;
        return this;
    }

    public Json value(long n) {
        separate();
        out.append(n);
        needComma = true;
        return this;
    }

    /** A finite number; NaN and infinities, which JSON lacks, are written as {@code null}. */
    public Json value(double d) {
        separate();
        out.append(Double.isFinite(d) ? Double.toString(d) : "null");
        needComma = true;
        return this;
    }

    public Json value(boolean b) {
        separate();
        out.append(b);
        needComma = true;
        return this;
    }

    public Json nullValue() {
        separate();
        out.append("null");
        needComma = true;
        return this;
    }

    public Json field(String name, String value) {
        return name(name).value(value);
    }

    public Json field(String name, long value) {
        return name(name).value(value);
    }

    public Json field(String name, double value) {
        return name(name).value(value);
    }

    public Json field(String name, boolean value) {
        return name(name).value(value);
    }

    @Override
    public String toString() {
        return out.toString();
    }

    /** A JSON string literal, or the JSON null literal for a missing value. */
    public static String quote(String s) {
        if (s == null) return "null";
        Json json = new Json();
        json.string(s);
        return json.out.toString();
    }

    private void separate() {
        if (needComma) {
            out.append(',');
        }
    }

    private void string(String s) {
        io.fginc.legio.operations.ServiceLines.append(out, s);
    }
}
