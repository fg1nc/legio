package io.fginc.legio.dataset.api;

/**
 * A record as the engine moves it: serialized key and value. Map entries and shuffled records
 * have both; records of a slice or of a job's result may have no key ({@code null}).
 */
public record Record(byte[] key, byte[] value) {}
