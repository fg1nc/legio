package io.fginc.legio.api;

import java.util.Objects;

/**
 * A condition on the entries of a map, written as the {@code where} of {@link Compute.Query}: up to 32
 * comparisons ({@code =}, {@code !=}, {@code <}, {@code <=}, {@code >}, {@code >=}) joined by
 * {@code and} and {@code or}, or {@code *} for every entry. It is text: a client sends no code.
 *
 * <pre>{@code
 * new MapPredicate("this = 'blocked' or this = 'closed'")
 * new MapPredicate("__key >= 'order-2027'")
 * }</pre>
 *
 * <p>{@code __key} is the key and {@code this} the value, both as the codecs wrote them: text. Quote
 * constants compared with them, {@code this = '42'}: a number never equals a text, and texts are ordered
 * as text ({@code '9' > '10'}). Other names are attributes of values stored as Java objects.
 *
 * @param where at most {@value #MAX_LENGTH} characters; its syntax is checked by the member that
 *              registers the listener or starts the operation
 */
public record MapPredicate(String where) {
    public static final int MAX_LENGTH = 4096;

    public MapPredicate {
        Objects.requireNonNull(where, "where");
        TextEntries.value(where);
        if (where.isBlank() || where.length() > MAX_LENGTH)
            throw new IllegalArgumentException("Expected a predicate of 1 to " + MAX_LENGTH + " characters");
    }
}
