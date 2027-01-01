<!-- Keep in sync with README.fr.md. -->

# Check the contract of services between members

[Français](README.fr.md)

This unpublished project provides a test echo through the public SPI of the member.
At compile time, it depends only on `legio-core` and its transitive API. Production
members have no dependency on this project.

## Trial with two JVMs

From the repository root, with JDK 25, run

```sh
./gradlew :legio-core:moduleSmoke :legio-service-test:moduleSmoke
```

The first test uses only the JARs of the core and of the API. It checks a map write
and a map read, then the refusal to start if the echo is requested without a provider.

The [second test](src/smoke/ServiceSmoke.java) creates an isolated local cluster. The data
member turns on the provider. The lite JVM that calls it has only the two
production JARs. It discovers the service, sends it three bytes and checks that they
come back identical. It then writes to a map that the data member reads back.
The test fails if the calling JVM has loaded the test module.

## Use in the test

The [Echo](src/main/java/io/fginc/legio/echo/Echo.java) provider implements
[`MemberService`](../legio-core/src/main/java/io/fginc/legio/spi/MemberService.java).
It is declared for the classpath in `META-INF/services` and for the module
path in `module-info.java`. No package of the provider is exported.

On the member that will run the echo, complete the cluster configuration.

```java
var echo = new ServiceDirectory.Capability("test.echo", 1);
builder.service(echo);
```

The calling member needs only the
[`ServiceDirectory`](../legio-core/src/main/java/io/fginc/legio/spi/ServiceDirectory.java) interface.
Once it has received the announcement, it selects a target in its local view.

```java
var echo = new ServiceDirectory.Capability("test.echo", 1);
var services = node.serviceDirectory();
var targets = services.targets(echo);
if (targets.isEmpty()) throw new IllegalStateException("Echo unavailable");
byte[] reply = services.request(targets.getFirst(), "echo", new byte[] {0, 1, -1}).join();
```

An empty list can mean that the discovery is still incomplete. The service can also
stop between the selection and the call. A `ServiceDirectory.Refused` error means
that the handler did not process the request. A reply lost after the send leaves
the result unknown. The client never retries automatically.

## Failure scenarios

```sh
./gradlew :legio-service-test:check \
  :legio-core:test --tests '*ServiceRegistryTest' --tests '*MessageFormatsTest' \
  :legio-core:simTest --tests '*SimulatedServiceTest' -Dlegio.sim.seeds=30
```

The [TCP tests](src/test/java/io/fginc/legio/echo/ServiceTest.java) cover, among other things,
selective activation, the isolation of instances and a close during a call.
The [simulation](../legio-core/src/test/java/io/fginc/legio/sim/SimulatedServiceTest.java)
restarts the same member, replays an old announcement and checks the placement of the maps.

## Check the Files and Streaming engines separately

```sh
./gradlew :legio-service-test:filesSmoke :legio-service-test:streamSmoke
```

[Files](src/smoke/FilesSmoke.java) and [Streaming](src/smoke/StreamSmoke.java)
each start in one JVM with their dependencies. The two members of each trial
belong to different clusters. Only one turns on the service. The first trial
rereads a file through `legio:` and checks that the file system is closed.
The second adds `legio-collections`, processes a local file and checks the output of the stream in a topic,
without a Legio NIO provider and without a Dataset engine.

To bring the two engines together, run `./gradlew :legio-service-test:interopSmoke`.
[This trial](src/smoke/EngineInterop.java) starts three members in one JVM with
three CP voters. A and B store the blocks. Only C, a lite member, runs the stream
with checkpoints. It reads a file through `legio:` and writes to another directory
of the same cluster. The test checks that each line appears only once.

## Submission without a local engine

```sh
./gradlew :legio-service-test:submissionSmoke
```

[The trial](src/smoke/SubmissionSmoke.java) uses two JVMs and two module
paths. The requester has only `io.fginc.legio.api`, `io.fginc.legio`,
`io.fginc.legio.collections`, `io.fginc.legio.dataset.client` and `io.fginc.legio.stream.client`. It checks the tracked
count of a map, an ordered collect and the read of a `legio:` file
into a topic. Only the lite JVM has the engines and the NIO provider.
