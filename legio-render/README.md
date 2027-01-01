<!-- Keep in sync with README.fr.md. -->

# Command rendering · Java 21

[Français](README.fr.md)

`io.fginc.legio:legio-render` turns the results of the portable API into text or JSON.
It uses [legio-operations-api](../legio-operations-api/README.md), which brings [legio-api](../legio-api/README.md).
The CLI and the server reports include it at runtime. Nuntius and the storage engine
can use the API without it.

Import `ComputeLines`, `MapLines` and `ServiceLines` from `io.fginc.legio.operations`.
Align the versions of the two modules with that of `legio-api`.

```kotlin
implementation("io.fginc.legio:legio-operations-api:$legioVersion")
runtimeOnly("io.fginc.legio:legio-render:$legioVersion")
```

The JDK loads the three providers through `ServiceLoader`, on the classpath
or the module path. A single-JAR assembly must keep the
`META-INF/services` files. If the provider is missing, the first rendering call names
the dependency to add. Map operations do not use these providers.

`./gradlew :legio-render:check` checks the outputs, the API alone and JPMS loading.
