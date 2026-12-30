package app.flow;

import java.io.Serializable;

public record Position(String desk, double amount) implements Serializable {}
