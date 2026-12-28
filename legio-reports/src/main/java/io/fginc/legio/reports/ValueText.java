package io.fginc.legio.reports;

import io.fginc.legio.spi.ValueRenderer;
import java.math.BigDecimal;
import java.util.HexFormat;

/// Formats a stream of structural events without access to the serializer, keys or application classes.
public final class ValueText implements ValueRenderer {
    public ValueText() {}

    @Override
    public Writer writer() {
        return new TextWriter();
    }

    /** The default serializer renders strings as JSON literals. Leave other descriptions alone. */
    @Override
    public String display(String text) {
        if (text.length() < 2 || !text.startsWith("\"") || !text.endsWith("\"")) return text;
        String value = text.substring(1, text.length() - 1);
        if (!value.contains("\\")) return value;
        var result = new StringBuilder();
        for (int i = 0; i < value.length(); i++) {
            char c = value.charAt(i);
            if (c == '\\') {
                if (++i == value.length()) return text;
                c = value.charAt(i);
                switch (c) {
                    case 'n' -> c = '\n';
                    case 'r' -> c = '\r';
                    case 't' -> c = '\t';
                    case 'u' -> {
                        if (i + 4 >= value.length()) return text;
                        try {
                            c = (char) Integer.parseInt(value, i + 1, i + 5, 16);
                        } catch (NumberFormatException invalid) {
                            return text;
                        }
                        i += 4;
                    }
                    case '"', '\\' -> {}
                    default -> {
                        return text;
                    }
                }
            }
            result.append(c);
        }
        return result.toString();
    }

    private static final class TextWriter implements Writer {
        private static final int HEX_PREVIEW = 32;
        private final StringBuilder out = new StringBuilder();

        @Override
        public String result() {
            return out.toString();
        }

        @Override
        public void scalar(Object value) {
            switch (value) {
                case String s -> quote(s);
                case Character c -> out.append('\'').append(c).append('\'');
                case byte[] b -> bytes(b);
                // A tiny published decimal may have billions of leading or trailing zeroes.
                case BigDecimal decimal ->
                    out.append(Math.abs((long) decimal.scale()) <= 4096 ? decimal.toPlainString() : decimal.toString());
                case null, default -> out.append(value);
            }
        }

        @Override
        public void custom(Object value) {
            out.append(value);
        }

        @Override
        public void enumeration(String type, String constant) {
            out.append(simpleName(type)).append('.').append(constant);
        }

        @Override
        public void javaStream(String type, int length) {
            out.append("<Java serialization: ")
                    .append(type)
                    .append(", ")
                    .append(length)
                    .append(" bytes>");
        }

        @Override
        public void emptyOptional() {
            out.append("Optional.empty");
        }

        @Override
        public void begin(Group group, String type) {
            switch (group) {
                case RECORD -> out.append(simpleName(type)).append('[');
                case SEQUENCE -> out.append('[');
                case MAP -> out.append('{');
                case OPTIONAL -> out.append("Optional[");
            }
        }

        @Override
        public void next() {
            out.append(", ");
        }

        @Override
        public void component(String name) {
            out.append(name).append('=');
        }

        @Override
        public void mapValue() {
            out.append('=');
        }

        @Override
        public void end(Group group) {
            out.append(group == Group.MAP ? '}' : ']');
        }

        private void bytes(byte[] b) {
            out.append("bytes[").append(b.length).append(']');
            if (b.length > 0) {
                out.append(' ').append(HexFormat.of().formatHex(b, 0, Math.min(b.length, HEX_PREVIEW)));
                if (b.length > HEX_PREVIEW) {
                    out.append('…');
                }
            }
        }

        private static String simpleName(String className) {
            return className.substring(className.lastIndexOf('.') + 1).replace('$', '.');
        }

        /** A JSON string literal: quotes, backslashes and control characters escaped (RFC 8259). */
        private void quote(String s) {
            out.append('"');
            for (int i = 0; i < s.length(); i++) {
                char c = s.charAt(i);
                switch (c) {
                    case '"' -> out.append("\\\"");
                    case '\\' -> out.append("\\\\");
                    case '\n' -> out.append("\\n");
                    case '\r' -> out.append("\\r");
                    case '\t' -> out.append("\\t");
                    default -> {
                        if (c < 0x20) {
                            out.append(String.format("\\u%04x", (int) c));
                        } else {
                            out.append(c);
                        }
                    }
                }
            }
            out.append('"');
        }
    }
}
