# Kotlin compatibility with Continuum

The current reference is [Swift main at 0060f3a](https://github.com/mtzaquia/continuum/tree/0060f3a051e02a18aaac0514cbae6b2e62445643). The original review covered the public API, implementation, consumer guides and all 11 test suites in [3.0.0-beta.3](https://github.com/mtzaquia/continuum/tree/v3.0.0-beta.3).

## Changes since beta.3

- [1abcac5](https://github.com/mtzaquia/continuum/commit/1abcac591dbbf216360af8561c96992c389e0e0f) removed `latest` and separated snapshot and page failures. [Consumer checks](../tests/api) verify the API change. [Load tests](../src/commonTest/kotlin/LoadParityTest.kt) cover silent supersession and caller cancellation. [Pagination tests](../src/commonTest/kotlin/PaginationTest.kt) cover waiting pages, preserved load errors, composition updates and cursor retry.
- [0060f3a](https://github.com/mtzaquia/continuum/commit/0060f3a051e02a18aaac0514cbae6b2e62445643) preserves the snapshot when a source cancels its request. The load tests check local reads, validation after a cache hit, remote fetches, writes and derived errors. The pagination tests verify that page cancellation still throws and leaves the cursor usable.

## Coverage by contract

The counts below refer to Swift test declarations. Kotlin groups related cases and iterates over alternatives within tests. They are separate suites, so comparing test counts alone cannot establish equivalence.

| Swift suite | Count | Kotlin evidence |
| --- | ---: | --- |
| BucketTests | 75 | [Bucket](../src/commonTest/kotlin/BucketTest.kt), [Observation](../src/commonTest/kotlin/ObservationTest.kt) and [Partitioned](../src/commonTest/kotlin/PartitionedTest.kt) cover replay, recovery, nullable values, explicit reset and per-key identity. Loading, edits and paging also use the focused suites below. |
| BucketTypeTests | 15 | [Collection parity](../src/commonTest/kotlin/CollectionParityTest.kt) checks duplicate handling, position versus key, reindexing and replacement. [Consumer compilation](../tests/api) checks read-only, mutable, local, snapshot, paginated and partitioned declarations. |
| LocalSourceTests | 32 | [Bucket](../src/commonTest/kotlin/BucketTest.kt), [Source ordering](../src/commonTest/kotlin/SourceOrderingTest.kt) and [Observation](../src/commonTest/kotlin/ObservationTest.kt) check canonical storage results, equal instances, explicit reads, invalidation and write consistency. |
| FreshnessTests | 22 | [Load parity](../src/commonTest/kotlin/LoadParityTest.kt) and [Pagination](../src/commonTest/kotlin/PaginationTest.kt) use a controllable clock for unvalidated, fresh, expired and unlimited snapshots. Full commits renew validation. Edits and pages preserve it. |
| MutationTests | 18 | [Mutation](../src/commonTest/kotlin/MutationTest.kt) and [Reconciliation](../src/commonTest/kotlin/ReconciliationTest.kt) cover typed plans, acknowledgment, server replacements, rollback, persistence failure and retry before page merge. |
| OperationOrderingTests | 23 | [Ordering](../src/commonTest/kotlin/OrderingTest.kt), [Source ordering](../src/commonTest/kotlin/SourceOrderingTest.kt) and [Reconciliation](../src/commonTest/kotlin/ReconciliationTest.kt) suspend reads, endpoints and writes to check sharing, supersession, queued work, reset and cancellation. |
| CompositionTests | 54 | [Composition](../src/commonTest/kotlin/CompositionTest.kt) and [Composition parity](../src/commonTest/kotlin/CompositionParityTest.kt) cover declared dependencies, required and optional inputs, mapped errors, retries, nested resets, shared loads and cancellation. |
| RelationshipInputTests | 16 | [Relationship parity](../src/commonTest/kotlin/RelationshipParityTest.kt) checks deduplication, parallel lookup, ordered failures, page changes, retry ownership, root refresh and eviction. |
| ObservationLifetimeTests | 5 | [Observation](../src/commonTest/kotlin/ObservationTest.kt) checks slow and late collectors. The [JVM lifetime probe](../tests/api/Lifetime.kt) checks release of a replaced seed and a cancelled collector's buffer while the bucket stays alive. |
| DiagnosticsTests | 10 | [Diagnostics](../src/commonTest/kotlin/DiagnosticsTest.kt) runs with emission compiled out and with it enabled. Checks include log levels, escaped names, redaction, operation correlation and concurrent access. |
| IsolationTests | 1 | [Partitioned](../src/commonTest/kotlin/PartitionedTest.kt) and [Source ordering](../src/commonTest/kotlin/SourceOrderingTest.kt) exercise shared values and operations from background workers. Kotlin has no Swift actor isolation requirement. |

## Kotlin-specific choices

- `snapshots` provides conflated current state, including idle. `updates` buffers published changes for active collectors, skips initial idle and delivers required reset boundaries. Equal updates are suppressed. A Swift Observation invalidation that reports exactly the same state has no equivalent event on a Kotlin `StateFlow`.
- Composition observes explicit sources. Pass `Input(stateFlow)` for a changing preference, select conditional inputs using Kotlin expressions and use `zip` for more than three inputs. Kotlin has no implicit dependency tracking inside arbitrary getters. A composition checks multi-input samples before transforming them. Independent sources do not form a transaction.
- Coroutine scopes, cancellation and `close()` control lifetime. Cancel collectors and the scope passed to `resolving` when their owner ends. There is no deterministic ARC deinitialization. Cancelling one caller leaves a shared load running. A completed confirmation survives cancellation unless reset has revoked ownership.
- Use `IdentifiedList` and an explicit ID selector. Positions use `items[index]`, IDs use `bucket[id]` or `items.lookup(id)`. A nested collection supplies an explicit merge function. Kotlin uses `Nothing` for the operation type of a read-only bucket.
- Diagnostics use standard output. The default name is `Bucket` because the generic parameter is erased. Supply a stable, non-sensitive name to distinguish repositories. The default artifact has emission disabled at compile time. Apple unified logging, SwiftUI observation, Swift packages, the Swift sample app and Ensemble integration remain in the Swift project.

## Reproduce the checks

On an Apple Silicon Mac with the Android SDK and Xcode installed, run the development variant first so the final Android artifact uses production settings.

```sh
./gradlew check assembleAndroidMain compileKotlinIosArm64 -PcontinuumDiagnostics=true
./gradlew check assembleAndroidMain compileKotlinIosArm64
./gradlew -I tests/api/check.gradle.kts checkApi checkLifetime
```

The consumer checks compile in a separate module against the Android classes. The generated matrix exercises valid and invalid calls on both direct buckets and selected partitions. The JVM lifetime probe uses weak references and explicit garbage collection, so it runs separately from the deterministic tests. A JVM configured to ignore explicit collection can make this probe inconclusive.
