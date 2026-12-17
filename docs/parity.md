# Kotlin compatibility with Continuum

The current reference is [Swift main at 3f72cf6](https://github.com/mtzaquia/continuum/tree/3f72cf66c91ee5bdeefd0485ac7e30ed56978c21). The original review covered the public API, implementation, consumer guides and all 11 test suites in [3.0.0-beta.3](https://github.com/mtzaquia/continuum/tree/v3.0.0-beta.3).

## Changes since beta.3

- [1abcac5](https://github.com/mtzaquia/continuum/commit/1abcac591dbbf216360af8561c96992c389e0e0f) removed `latest` and separated snapshot and page failures. [Consumer checks](../tests/api) verify the API change. [Load tests](../src/commonTest/kotlin/LoadParityTest.kt) cover silent supersession and caller cancellation. [Pagination tests](../src/commonTest/kotlin/PaginationTest.kt) cover waiting pages, preserved load errors, composition updates and cursor retry.
- [0060f3a](https://github.com/mtzaquia/continuum/commit/0060f3a051e02a18aaac0514cbae6b2e62445643) preserves the snapshot when a source cancels its request. The load tests check local reads, validation after a cache hit, remote fetches, writes and derived errors. The pagination tests verify that page cancellation still throws and leaves the cursor usable.
- `edf2ea8` adds `Source` and `PaginatedSource`. [Composition tests](../src/commonTest/kotlin/CompositionTest.kt) cover indexed access through source interfaces, observable external updates, independent inputs and identity-based load sharing.
- `fdbf3e7` separates reset from removal. [Source ordering tests](../src/commonTest/kotlin/SourceOrderingTest.kt) verify retained rows, available null, explicit removal and restoration of unconfirmed writes before reset.
- `d6b0cf2` separates pagination from remote loading. [Consumer compilation](../tests/api) checks policies and page operations across four loading kinds, including partitions.
- `b04e6f5` adds [local paging](../src/commonTest/kotlin/LocalPageTest.kt), including query restarts, retained cursors, edited windows, nested merges, invalidation and supersession.
- `042a9ff` lets callers leave shared loads promptly. [Load tests](../src/commonTest/kotlin/LoadParityTest.kt) hold active work open while cancelling callers, including requests queued behind mutations, writes and the first page.
- [298c587](https://github.com/mtzaquia/continuum/commit/298c587d86d22e8aaf9dfc4f6cb7faca644142cd) splits explicit loading, paging and mutation into independent capabilities. [Partition tests](../src/commonTest/kotlin/PartitionedTest.kt) check that narrower views share the same keyed instance. [Composition tests](../src/commonTest/kotlin/CompositionTest.kt) exercise combined capabilities and policy forwarding for direct and adapted custom sources. The [consumer matrix](../tests/api/check.gradle.kts) checks both permitted and rejected capabilities.
- [b6e1f50](https://github.com/mtzaquia/continuum/commit/b6e1f50cfdba7b5f807b72ed2fc16a83b96b04e5) adds independent `Resetting` and makes all six Swift capabilities `Sendable`. [Partition tests](../src/commonTest/kotlin/PartitionedTest.kt) cover reset through a narrow view and concurrent refreshes in child coroutines. [Source ordering tests](../src/commonTest/kotlin/SourceOrderingTest.kt) verify that a failed reset propagates through the interface and restores the snapshot. Kotlin has no equivalent compile-time `Sendable` check for arbitrary implementations or payloads.
- [Changes since beta.5](https://github.com/mtzaquia/continuum/compare/d923d1a...3565a5c) replace operation dispatch with named mutations. The final Swift revision refreshes after endpoint success and reserves confirmation callbacks for remote-backed buckets. [Remote mutation tests](../src/commonTest/kotlin/RemoteMutationTest.kt) cover typed outputs, bound operations, refresh errors, pagination, reset and queue ownership. [Consumer checks](../tests/api/Rejected.kt) reject endpoint calls in local builders and incorrect input or output types.
- [3f72cf6](https://github.com/mtzaquia/continuum/commit/3f72cf66c91ee5bdeefd0485ac7e30ed56978c21) adds synchronous `RemoteLoading.markStale()`. [Stale mark tests](../src/commonTest/kotlin/StaleMarkTest.kt) cover silent per-key invalidation, overlapping fetches, cancellation, storage commits, reset, edits and retrying a failed refresh without repeating the endpoint.

## Coverage by contract

The counts below refer to Swift test declarations. Kotlin groups related cases and iterates over alternatives within tests. They are separate suites, so comparing test counts alone cannot establish equivalence.

| Swift suite | Count | Kotlin evidence |
| --- | ---: | --- |
| BucketTests | 80 | [Bucket](../src/commonTest/kotlin/BucketTest.kt), [Observation](../src/commonTest/kotlin/ObservationTest.kt) and [Partitioned](../src/commonTest/kotlin/PartitionedTest.kt) cover replay, recovery, nullable values, explicit reset and per-key identity. Loading, edits and paging also use the focused suites below. |
| BucketTypeTests | 25 | [Collection parity](../src/commonTest/kotlin/CollectionParityTest.kt) checks duplicate handling, position versus key, reindexing and replacement. [Consumer compilation](../tests/api) checks all six capabilities on direct buckets and keyed partitions. |
| LocalSourceTests | 34 | [Bucket](../src/commonTest/kotlin/BucketTest.kt), [Source ordering](../src/commonTest/kotlin/SourceOrderingTest.kt) and [Observation](../src/commonTest/kotlin/ObservationTest.kt) check canonical storage results, equal instances, explicit reads, invalidation and write consistency. |
| FreshnessTests | 32 | [Load parity](../src/commonTest/kotlin/LoadParityTest.kt) and [Pagination](../src/commonTest/kotlin/PaginationTest.kt) use a controllable clock for unvalidated, fresh, expired and unlimited snapshots. Full commits renew validation. Edits and pages preserve it. |
| MutationTests | 20 | [Mutation](../src/commonTest/kotlin/MutationTest.kt) and [Reconciliation](../src/commonTest/kotlin/ReconciliationTest.kt) cover typed confirmations, acknowledgment, server replacements, rollback, persistence failure and retry before page merge. |
| OperationOrderingTests | 28 | [Ordering](../src/commonTest/kotlin/OrderingTest.kt), [Source ordering](../src/commonTest/kotlin/SourceOrderingTest.kt) and [Reconciliation](../src/commonTest/kotlin/ReconciliationTest.kt) suspend reads, endpoints and writes to check sharing, supersession, queued work, reset and cancellation. |
| CompositionTests | 54 | [Composition](../src/commonTest/kotlin/CompositionTest.kt) and [Composition parity](../src/commonTest/kotlin/CompositionParityTest.kt) cover declared dependencies, required and optional inputs, mapped errors, retries, nested resets, shared loads and cancellation. |
| RelationshipInputTests | 16 | [Relationship parity](../src/commonTest/kotlin/RelationshipParityTest.kt) checks deduplication, parallel lookup, ordered failures, page changes, retry ownership, root refresh and eviction. |
| ObservationLifetimeTests | 6 | [Observation](../src/commonTest/kotlin/ObservationTest.kt) checks slow and late collectors. The [JVM lifetime probe](../tests/api/Lifetime.kt) checks the lifetime of a saved mutation, release of a replaced seed and a cancelled collector's buffer while the bucket stays alive. |
| DiagnosticsTests | 10 | [Diagnostics](../src/commonTest/kotlin/DiagnosticsTest.kt) runs with emission compiled out and with it enabled. Checks include log levels, escaped names, redaction, operation correlation and concurrent access. |
| IsolationTests | 1 | [Partitioned](../src/commonTest/kotlin/PartitionedTest.kt) and [Source ordering](../src/commonTest/kotlin/SourceOrderingTest.kt) exercise shared values and operations from background workers. Kotlin has no Swift actor isolation requirement. |

## Kotlin-specific choices

- Swift combines protocols with `&`. Kotlin functions combine interfaces with generic `where` constraints. Kotlin retains `PaginatedSource<T>` as a named combination of `Source<T>` and `Paginating` for properties. A `Partitioned` value can be exposed through any of its capabilities while retaining one instance per key.
- Kotlin factories select a loading type and provide a mutable subclass when the caller supplies a mutation builder. `MutationScope<T>` exposes local edits and `RemoteMutationScope<T>` adds endpoints. Kotlin uses a callable `Mutation<I, O>` that returns `O` directly. All use the same bucket implementation. An explicit base `Bucket` type retains its loading and paging extensions but loses the more specific interface types.
- Use `LocalPageSource.initial` for lists, `LocalPageSource.identified` for indexed rows and `initial(append = ...)` for a custom merge. Separate names preserve the ID type without relying on overload selection between list and identified list lambdas.
- `snapshots` provides conflated current state, including idle. `updates` buffers published changes for active collectors, skips initial idle and delivers required reset boundaries. Equal updates are suppressed. A Swift Observation invalidation that reports exactly the same state has no equivalent event on a Kotlin `StateFlow`.
- Composition observes explicit sources. Pass sources directly, use `Input(stateFlow)` for a changing preference and `a.combine(b)` to group inputs by their latest values. Kotlin has no implicit dependency tracking inside arbitrary getters. A composition checks multi-input samples before transforming them. Independent sources do not form a transaction.
- Coroutine scopes, cancellation and `close()` control lifetime. Cancel collectors and the scope passed to `resolving` when their owner ends. There is no deterministic ARC deinitialization. Cancelling one caller leaves a shared load running. A completed confirmation survives cancellation unless reset has revoked ownership.
- Use `IdentifiedList` and an explicit ID selector. Positions use `items[index]`, IDs use `bucket[id]` or `items.lookup(id)`. A nested collection supplies an explicit merge function.
- Diagnostics use standard output. The default name is `Bucket` because the generic parameter is erased. Supply a stable, non-sensitive name to distinguish repositories. The default artifact compiles out optional diagnostics and retains redacted confirmation and rollback write failures. Apple unified logging, SwiftUI observation, Swift packages, the Swift sample app and Ensemble integration remain in the Swift project.

## Reproduce the checks

On an Apple Silicon Mac with the Android SDK and Xcode installed, run the development variant first so the final Android artifact uses production settings.

```sh
./gradlew check assembleAndroidMain compileKotlinIosArm64 -PcontinuumDiagnostics=true
./gradlew check assembleAndroidMain compileKotlinIosArm64
./gradlew -I tests/api/check.gradle.kts checkApi checkLifetime
```

The consumer checks compile in a separate module against the Android classes. The generated matrix exercises valid and invalid calls on both direct buckets and selected partitions. The JVM lifetime probe uses weak references and explicit garbage collection, so it runs separately from the deterministic tests. A JVM configured to ignore explicit collection can make this probe inconclusive.
