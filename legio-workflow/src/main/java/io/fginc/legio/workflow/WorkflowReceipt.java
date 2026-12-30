package io.fginc.legio.workflow;

import java.time.Instant;

/// The cluster has taken charge of a workflow: it goes on without the member that submitted it, and
/// after the stop of every member.
///
/// @param id identifier of the workflow
/// @param definition SHA-256, in hexadecimal, of the whole definition: the same for the same request
/// @param acceptedAt when it was first recorded, on the clock of the member that submitted it
/// @param created true when this call recorded the workflow, false when it found the one an earlier identical
///     request had recorded, whatever its state now
public record WorkflowReceipt(String id, String definition, Instant acceptedAt, boolean created) {}
