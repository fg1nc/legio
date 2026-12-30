[Legio guides](../README.md) / [Reference](../../REFERENCE.md) · [Français](serialization.fr.md)

<!-- Keep in sync with serialization.fr.md. -->

# Serializers

Keys and values are written in a compact format: a type identifier (1 byte in general),
then the value, with integers in variable length. Only the JVM that reads a value deserializes it; the
nodes that store it do not need its classes.

| Values | Format |
|---|---|
| `null`, `Boolean`, `Byte`, `Short`, `Character`, `Integer`, `Long`, `Float`, `Double`, `String`, `byte[]` | Compact, built in |
| `UUID`, `BigInteger`, `BigDecimal`, `Instant`, `LocalDate`, `LocalTime`, `LocalDateTime`, `OffsetDateTime`, `ZonedDateTime`, `Duration`, `Period`, `Optional` | Compact, built in |
| Any `List`, any `Set`, any `Map` of supported values | Read back as `ArrayList`, `LinkedHashSet`, `LinkedHashMap` (iteration order kept) |
| Records and enums | Compact, without Java serialization; class name in the bytes, or identifier if registered |
| Class with a registered `TypeSerializer` | What the serializer writes, preceded by its identifier |
| Other `Serializable` object | Java serialization, if it is not disabled |

```java
LegioConfig config = LegioConfig.builder()
        .registerType(Order.class, 100)          // record: stable identifier instead of the class name
        .registerType(Status.class, 101)         // enum: written by constant name
        .typeSerializer(new MoneySerializer())   // other class: TypeSerializer<Money>, identifier 102
        .javaSerialization(false)                // refuses Java serialization, on write and on read
        .build();
```

- **Identifiers**: from 64 upward (below that, reserved for Legio), one byte up to 127. Each JVM
  that reads or writes the type must register it with the same identifier. An identifier is part
  of the stored format: never reuse it for another type. An unknown identifier on read
  gives an error that names it.
- **Records without registration**: written with their full class name, loaded again on read by
  the class loader of the thread, then the one of Legio. Renaming or moving the class makes the
  values already written unreadable; registering an identifier avoids that and saves the bytes of the name.
- **Evolution of a record**: each component is written with its name and its length; the read
  matches by name and goes through the canonical constructor (which can complete or refuse values).
    - component added since the write: `null`, `0` or `false`;
    - component removed: ignored, even if its type no longer exists on the reader’s side;
    - components reordered: no effect;
    - component **renamed**: it is a removal plus an addition, the value is lost;
    - component whose **type changes**: error on read that names the component (keep the old
      name for the old type, give a new name to the new one).
- **Enums**: written by constant name; adding or reordering constants is safe,
  renaming or removing a constant that is still stored gives an error on read.
- **Access**: in a modular application, a non-public record must be in a package opened
  to the module `io.fginc.legio` (`opens ... to io.fginc.legio`).
- **Depth**: 256 nesting levels at most (collections, `Optional`, records, registered
  types). Beyond that, the write fails, and deeper bytes are refused on read.
- **Keys**: two keys are equal if their bytes are. Avoid `HashSet` and `HashMap` as keys
  (the iteration order, hence the bytes, can differ for two equal values).
- **Java serialization**: as a last resort for `Serializable` objects without another format.
  `javaSerialization(false)` (or `LEGIO_JAVA_SERIALIZATION=false`) refuses it: the write fails with
  the name of the class, and so does the read of a value written that way. This also keeps Java
  deserialization, and the code it can execute, out of the JVM. When it is enabled, the read
  accepts only the classes of its allowlist: the JDK (`java.base`), Legio, the registered
  types and `LEGIO_JAVA_SERIALIZATION_ALLOW` (see [Security](security.md#security)).
- **Text rendering** (`Serializer.describe`, used by the web console and `LegioMap.describeEntries()`):
  with [legio-reports](../../legio-reports/README.md), the default serializer reads the stored structure without loading a class or executing
  application code (records and enums named by their simple name, Java-serialized values by their
  class name alone); a type with a `TypeSerializer` registered on the JVM is read by it and shown by its
  `toString()`. A custom serializer renders `fromBytes(...).toString()` by default.

For a typical order (record of 6 components, 3 lines, `BigDecimal`, `UUID`, enum): 215 bytes
when registered, 304 without registration, 1,030 with Java serialization; write then read in
1.2 µs, 2.3 µs and 15 µs.
