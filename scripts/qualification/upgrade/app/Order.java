package app;

import java.io.Serializable;

/** A value of the application. Its bytes stay on disk from one version to the next: keep its name and its shape. */
public record Order(String customer, long amount) implements Serializable {}
