package io.fginc.legio.spring.boot.cache;

/**
 * What a cache stores for a {@code null} result. A record: Legio stores it by class name, without Java
 * serialization, and every instance is equal.
 */
record StoredNull() {}
