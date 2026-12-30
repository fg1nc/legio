package io.fginc.legio.api;

/**
 * One element that entered or left a queue or a set, as an {@link ItemListener} receives it.
 *
 * @param value the element; {@code null} without {@code includeValue}
 */
public record ItemEvent<E>(Type type, E value) {

    public enum Type {
        ADDED,
        REMOVED
    }
}
