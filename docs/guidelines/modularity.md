[Français](modularity.fr.md)

<!-- Keep in sync with modularity.fr.md. -->

**Guideline — Simple modules and a split that keeps the core strong**  
*(applies to Legio and to any future module)*

### 1. Founding principle
The core (`legio-core` + `legio-api`) must stay **small, predictable, testable and independent**.  
Everything that is not indispensable to the basic contract (distributed map + membership + partitioning + replication + transport) goes out.  
If a feature can live in a separate module without forcing the core to change, it **must** go out.

Goal: anyone can read, test and reason about the core without knowing Spring, Kafka, Calcite, Parquet, GraalPy, etc.

### 2. What belongs to the core
Only what the minimal contract of a node requires:

- Membership (SWIM) and failure detection
- Partition placement and migrations
- Local storage of entries + basic replication
- Transport and internal protocol
- Default compact serialization
- Map API (`LegioMap` / `ConcurrentMap`) and atomic operations on a key
- Strictly necessary cross-cutting mechanisms (logical clock, membership/partition events, minimal SPI)

Everything else is a candidate for extraction.

### 3. Splitting rules (non-negotiable)

| Rule | Application |
|-------|-------------|
| **Zero third-party dependency in the core** | No external library in `legio-core` or `legio-api`. Not even a "small" one. |
| **One responsibility = one module** | One module = one reason to change. No "kitchen sink". |
| **The core does not know the modules** | Modules implement SPIs or rely on the public API. Never the reverse. |
| **Dependencies only go down** | Strict respect of the layers already defined + ArchUnit. No "just for this case" exception. |
| **Narrow interface** | A module exposes the minimum. No leak of internal types. |
| **Isolated testability** | It must be possible to test a module with a mocked core or a minimal cluster. |
| **No business logic in the core** | The core knows nothing about datasets, topics, files, SQL queries, near caches, etc. |

### 4. Criteria to create (or keep) a separate module

Create or extract a module as soon as **at least one** of these conditions is true:

1. It introduces an external dependency (even an optional one).
2. It has its own lifecycle or its own configuration.
3. It is not used by 100% of deployments (e.g. Kafka, SQL, Parquet, Python, JCache, Prometheus metrics, console, CLI…).
4. It significantly increases the surface of the core to test or to reason about.
5. It can evolve at a different pace from the core.

If the answer is "no" to all five, it can stay in the core. Otherwise, it goes out.

### 5. What must never enter the core

- Connectors (Kafka, JDBC, Parquet, CSV…)
- Planners / query engines (Calcite, Dataset engine, Stream processing)
- Framework integrations (Spring Boot, Quarkus, Micronaut)
- UI / CLI / reports / console
- Advanced metrics, tracing, OpenTelemetry
- Application-level encryption, near cache, off-heap (unless absolutely critical to the basic contract — and even then, prefer an SPI)
- Any code that speaks HTTP, JSON or YAML, or that knows a specific file format

### 6. Review process (mandatory for any PR that touches the core or creates a module)

Before the merge, justify the five answers in the PR description (see the [template](../../.github/pull_request_template.md)).
If the PR adds an SPI to the core and creates a module, evaluate the SPI and its implementation separately.

1. Is this logic indispensable to the minimal contract (§2)? Which guarantee would disappear without it?
2. Can a module provide it through the public API or an SPI, without the core depending on that module?
3. Does one of the five criteria of §4 apply (for example an external dependency, or a lifecycle or configuration of its own)?
4. Does the core stay readable and testable without loading the optional modules? Which test shows it?
5. Do the ArchUnit tests pass without relaxing the rules? Give the command and the result.

In the `### Modularité` (Modularity) section, fill in the table of the template or write five answers numbered
from 1 to 5 on separate lines. If the PR creates an SPI and its implementation, plan one column
for each. Even a change limited to the tests, the build or the documentation of the core
deserves a short answer that states its effect on the contract. The [presence check](../CONTRIBUTING.md#modularity)
spots the changes to the two core modules and the new `build.gradle` or
`build.gradle.kts` files in the first-level subprojects. The human review decides on the substance.

**Decide on the location with answers 1 to 3.**

- **Core** possible only for **yes, no, no**, subject to §§3 and 5.
  For the exception of §5 (application-level encryption, near cache or off-heap), show that the minimal contract requires it and that an SPI is not enough.
- **Separate module** if answer 1 is **no**, answer 2 is **yes** or answer 3 is **yes**.
  If the API is missing, limit the addition to the core to the minimal SPI and apply the same grid to it.

**In both cases**, answers 4 and 5 must be **yes**. Any uncertain answer blocks the merge.
Clarify the choice or extract the logic concerned, then check the five answers again.

### 7. Concrete examples for Legio

| Feature | Decision | Reason |
|----------------|----------|--------|
| Map + replication + SWIM | Core | Basic contract |
| Replicated files (`legio:`) | Module or very isolated layer | Not necessary for 100% of uses |
| Dataset / SQL / Calcite | Module (`legio-sql`, `legio-dataset-*`) | Dependencies + complexity |
| Kafka source/sink | Module | External dependency |
| Spring Boot starter | Module | Framework |
| Near cache / off-heap | Module or SPI | Optimization, not contract |
| CLI / console / reports | Modules | Tools |
| End-to-end encryption | Preferably a module / wrapper | The core stores bytes |

### 8. Final golden rule
> **If you hesitate, it does not go in the core.**

The core must fit in one person's head.  
It must be possible to ignore each module without breaking the basic contract.
