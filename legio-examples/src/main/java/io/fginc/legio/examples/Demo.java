package io.fginc.legio.examples;

import java.util.Objects;

/**
 * One demo of {@link Demos}: its theme, a name to run it by ({@code ./gradlew demo -Pdemo=<name>}), a one-line
 * description for the list, and its body.
 *
 * @param theme       where the lists of demos show it
 * @param name        lower case, words separated by {@code -}; unique among the demos
 * @param description what the demo shows, one line
 * @param body        the demo itself
 */
public record Demo(DemoTheme theme, String name, String description, Body body) {

    /** The code of a demo: starts its nodes, shows a feature through {@code out}, stops its nodes. */
    @FunctionalInterface
    public interface Body {
        /**
         * Runs the demo. Throws when something the demo shows does not happen (see {@link Expect}), so
         * that the smoke test fails when an API stops behaving as the demo says.
         */
        void run(DemoOutput out) throws Exception;
    }

    public Demo {
        Objects.requireNonNull(theme, "theme");
        Objects.requireNonNull(name, "name");
        Objects.requireNonNull(description, "description");
        Objects.requireNonNull(body, "body");
        if (!name.matches("[a-z][a-z0-9-]*")) {
            throw new IllegalArgumentException("demo name must be lower case words separated by '-': " + name);
        }
    }

    /** The name, as test reports show it. */
    @Override
    public String toString() {
        return name;
    }
}
