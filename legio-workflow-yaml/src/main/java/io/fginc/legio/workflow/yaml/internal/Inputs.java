package io.fginc.legio.workflow.yaml.internal;

import io.fginc.legio.dataset.api.Row;
import io.fginc.legio.workflow.DatasetInputs;
import io.fginc.legio.workflow.Output;
import java.util.List;

/// What a step of the workflow reads, for the [Plan] it computes.
///
/// @param steps outputs of other steps
/// @param maps frozen copies of maps
public record Inputs(DatasetInputs data, List<Output<Row, Stored>> steps, List<Output<Object, Row>> maps) {}
