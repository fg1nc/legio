package io.fginc.legio.internal.partition;

/**
 * Where an event stands in its partition's stream, as the primary gives it out.
 *
 * @param mark  this event: the primary's epoch and the event's number in it
 * @param prior the latest event of earlier epochs the primary knew of when it took the partition:
 *              a subscriber that has seen it, or later, missed nothing before {@code mark}'s epoch
 */
public record EventPosition(EventMark mark, EventMark prior) {}
