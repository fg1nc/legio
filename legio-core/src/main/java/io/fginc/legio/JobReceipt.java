package io.fginc.legio;

import java.time.Instant;

/**
 * The cluster has taken charge of a detached job: its steps and its rights are recorded, and the
 * submitting JVM can stop. Given by {@link ClusterJobs#submitDetached}.
 *
 * @param id         identifier to follow the job with, from any authorized member
 * @param definition SHA-256 of the recorded definition, in hexadecimal: the same for the same request
 * @param acceptedAt when the job was first recorded, on the clock of the member that submitted it
 * @param created    {@code true} when this call recorded the job, {@code false} when it found the one an
 *                   earlier identical request had recorded, whatever its state now
 */
public record JobReceipt(String id, String definition, Instant acceptedAt, boolean created) {}
