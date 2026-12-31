package io.fginc.legio.workflow.yaml.internal;

import java.io.Serializable;

/// One column of the rows between two steps.
public record Column(String name, Type type) implements Serializable {}
