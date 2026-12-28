package io.fginc.legio.spi;

/** One entry of a partition: the map it belongs to, its serialized key and its versioned value. */
public record StoredEntry(String map, byte[] key, Versioned value) {}
