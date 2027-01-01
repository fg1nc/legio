<!-- Keep in sync with README.fr.md. -->

# First Legio cluster in three JVMs

[Français](README.fr.md)

This run performs the [qualification of the first deployment](../../../docs/reference/member-capabilities.md#test-the-placement-of-computations).
It needs a JDK 25, the wrapper of the repository, access to Maven Central and
free ports on the loopback. From the repository root, run

```sh
./gradlew --max-workers=3 --console=plain -I scripts/qualification/first-cluster/publish.gradle firstCluster
```

[The publication script](publish.gradle) builds the artifacts of this
revision and publishes them to a temporary Maven repository. [The consumer](build.gradle)
is an independent Gradle project. It reuses the Gradle distribution of the wrapper
and starts with an empty dependency cache, without a shared read-only cache.
It resolves the `io.fginc.legio` group exclusively from this temporary repository and the
other libraries from Maven Central. The usual caches are left in place.

## Course of the run

1. [A and B](Storage.java) declare only `io.fginc.legio:legio`. The
   `legio-api` module comes transitively. A writes `prix[pomme] = 3`. B joins A,
   waits for two complete copies (`SAFE`), then reads the value with `Consistency.ALL`.
   A also writes a block before B arrives. B checks that it is rebuilt in
   its own storage, without the Files JAR on either of the two JVMs.
2. [C](Worker.java) joins the cluster without storing partitions. It declares
   `legio-dataset`, `legio-files` and `legio-sql`, which brings the Parquet reader.
   It turns on Dataset and Files, changes a key on a primary without a compute engine
   and checks the result with a filtered query. It counts one entry in `prix`, then writes three
   sales to `legio:/data/ventes.parquet`. The SQL query filters Lyon over
   two row groups. It must return two sales for a total of 10.
   The job tracking must assign the tasks to C only.
3. B observes C as the only Dataset executor, makes it leave and waits for its
   announcement to disappear. B then writes `prix[poire] = 4`, which A reads back.
   Finally, A stops. B must reread the block and the two values, then report `AT_RISK`.
   The data is in memory and disappears when B closes.

## Evidence

Each run prints its directory `build/qualification/first-cluster-…`.
The process ends with an error if a check fails. The directory
contains, among others, the following files.

- `runtimeClasspath.txt` lists the two storage artifacts. The script also checks
  the content of the JARs, the JPMS modules of A and B and the absence of an NIO
  provider `legio:` on these two members.
- `workerRuntimeClasspath.txt` lists the dependencies resolved for C.
  None of the three JVMs requires `legio-stream`.
- `A.classes.log`, `B.classes.log` and `C.classes.log` record the class
  loading of each JVM. The script refuses the compute,
  coordination, files, streaming or SQL engines on A and B, including the
  old internal packages. On C, it requires the classes of compute, Dataset,
  Files, SQL and Parquet and refuses the streaming engine.

The repository and the temporary caches stay in this same directory for
inspection. You can delete it after the verification.

## Placement with five JVMs

Add `-Pmixed` to test the same operations with three lite executors
that resolve different dependencies.

```sh
./gradlew --max-workers=3 --console=plain -I scripts/qualification/first-cluster/publish.gradle -Pmixed firstCluster
```

| JVM | Modules and role |
|---|---|
| A and B | Storage, with the core and the API |
| C | Dataset, SQL, Parquet and Files |
| D | Dataset and Files |
| E | Dataset, SQL and Parquet |

[Members D and E](Peer.java) join the cluster before C. B checks that
their separate announcements provide no executor able to read the Parquet
file on `legio:`. C then joins the cluster. A Dataset read
checks that C processes the two row groups. The SQL query then checks
the aggregated result and the executors of all the stages. Only C can read the
file. The SQL stages without a read can also use E.

After C leaves, B checks again that there is no compatible reader.
D and E each check that a count that requires both capabilities is refused.
They then run an ordinary count before they stop in turn. The
consumer keeps the dependency lists and the loading traces of the
five JVMs in the directory of the trial.

## SQL submission with six JVMs

```sh
./gradlew --max-workers=3 --console=plain -I scripts/qualification/first-cluster/publish.gradle -Premote firstCluster
```

This variant repeats the trial with five JVMs. [F](Planner.java) joins the cluster
as a lite member with the Dataset, SQL and Files client. The consumer
checks in `plannerRuntimeClasspath.txt` that the client is present and that
the Dataset, Compute, Coordination and Streaming engines are absent.

F prepares the query on the sales of the file written by C. It must receive a
total of 10 for Lyon and find the tracking of the job again. F takes part in no
stage. Only C can read the file. E can run SQL stages without a read.
D can coordinate the opaque plan even without SQL. The check also observes that
F announces no Dataset service.
