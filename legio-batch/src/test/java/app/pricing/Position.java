package app.pricing;

import java.io.Serializable;

/// A value of the application, known to the members only through its JAR.
public record Position(String book, long amount) implements Serializable {}
