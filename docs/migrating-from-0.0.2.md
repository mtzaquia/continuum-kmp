# Migrate from 0.0.2 to 0.0.11

Change the version of `io.github.mtzaquia:continuum` to `0.0.11` and rebuild modules that expose bucket types. The [Maven repository and platform coordinates](../README.md#installation) are unchanged. Keep `import com.mtzaquia.continuum.*`. If you want generated edit names, use the [optional Gradle plugin](../README.md#generate-mutation-calls) in the module that defines them.

If you already use `0.0.3` or `0.0.9`, update the runtime and optional plugin together. Review [callback dispatch](#check-callback-dispatch) and move invalidation to the bucket. The `resolving` signature is unchanged.

Start with bucket declarations and mutation callers. Existing `Source<T>` readers, load policies, `Partitioned` factories and two-callback storage declarations can stay as they are.

## Update bucket types and capabilities

Prefer an inferred bucket type in the repository. Accept the narrowest [capability](../README.md#choose-capabilities) at the screen boundary.

| In 0.0.2 | In 0.0.11 |
| --- | --- |
| `Bucket<T, Op, R>` | `Bucket<T, R>` for a general bucket. Keep the concrete mutable type to expose edits. |
| `RemoteBucket<T, Nothing>` | `RemoteBucket<T>` or `Source<T>` for a reader |
| `RemoteBucket<T, Op>` with edits | `MutableRemoteBucket<T, M>` where `M` is the mutation set or one `Mutation<I, O>` |
| `PaginatedBucket<T, Op, R>` | `PaginatedBucket<T, R>` or `PaginatedSource<T>` for observation and paging |
| `Mutating<Op>` with `mutate(op)` | `Mutating<PostEdits>` for a group or `Mutation<Rename, Post>` for just the rename operation |
| A custom `RemoteLoading` implementation | Implement `markStale()` as well as `load(policy)` |

The same change applies to local and paginated concrete types. Remote pages of plain lists append by default, including on editable buckets. Indexed pages merge by ID. Supply a custom `PaginatedLocalSource` to change how pages merge.

## Replace mutation plans with bound calls

In 0.0.2 the bucket received an operation and built a `MutationPlan` on each call. The `mutations` builder now runs once for the bucket. Each operation receives its input when invoked and edits the latest value when it reaches the front of the queue.

For a single local operation, replace `MutationPlan.updateValue` with the scope's `updateValue`. The call stays `counter.mutate(2)`.

```kotlin
val counter = Bucket(LocalSource.memory(0)) {
    updateValue { count, delta: Int -> count + delta }
}
counter.mutate(2)
check(counter.value.get() == 2)
```

For named edits, replace operation dispatch with properties. This [tested example](../tests/consumer/shared/src/commonMain/kotlin/Posts.kt) takes a fetch function and a save function. It optimistically changes a title and returns the post confirmed by the service.

```kotlin
import com.mtzaquia.continuum.*

data class Post(val id: Int, val title: String)
data class Rename(val id: Int, val title: String)

@MutationSet
class PostEdits(
    scope: RemoteMutationScope<IdentifiedList<Int, Post>>,
    save: suspend (Rename) -> Post,
) {
    val rename by scope.updateItem(
        Rename::id,
        edit = { post, change -> post.copy(title = change.title) },
    ) { change -> MutationConfirmation.updated(save(change)) }
}

fun postsBucket(
    fetch: suspend () -> List<Post>,
    save: suspend (Rename) -> Post,
    local: LocalSource<IdentifiedList<Int, Post>> = LocalSource.memory(),
) = Bucket(
    remote = RemoteSource.snapshot { IdentifiedList(fetch(), Post::id) },
    local = local,
    mutations = { PostEdits(this, save) },
)
```

Keep the bucket in the repository. With the generated `rename` extension in scope, a caller can save the bound operation or invoke it directly.

```kotlin
posts.load()
posts.error?.let { throw it }
val rename: Mutation<Rename, Post> = posts.rename
val saved: Post = rename(Rename(7, "Published"))
```

Without code generation, omit `@MutationSet` and use `posts.mutation(PostEdits::rename)` or declare [one extension per name](../README.md#expose-named-operations). A builder that returns one operation exposes `mutate` automatically. Local operations use `MutationScope`. Endpoints and confirmation callbacks require a remote source and `RemoteMutationScope`.

## Check callback dispatch

Kotlin 0.0.3 introduced Swift's [synchronous binding](https://github.com/mtzaquia/continuum/commit/65878dabc26f5e49c8ca6c4b2d6ccc8229776f43) and [background callbacks](https://github.com/mtzaquia/continuum/commit/ffd420b2c6b96a3f27ff9f48e149bef2590a691b) changes. You can bind `posts.rename` synchronously from any thread. Keep the declaration side-effect free. Calling it uses the bucket's current queue.

Review custom stores and endpoints that relied on the caller's UI dispatcher. [Source callbacks and endpoints](../README.md#callback-dispatch-and-ordering) start on `Dispatchers.Default`. Synchronous edits use the invoking coroutine. A bucket serializes its own store access, so coordinate shared storage across buckets separately.

In `0.0.9`, relationship resolvers also run on `Dispatchers.Default`. A scope tied to the UI still controls the lifetime of those lookups. Move any UI work out of the resolver and coordinate mutable state shared by calls for different IDs. [Deduplication, retry and error ordering](../README.md#derived-values-and-relationships) follow the root collection.

## Handle the result once

| Previous API | Current behavior |
| --- | --- |
| `MutationPlan.noChange`, `update`, `updateValue`, `updateItem` | Use the same names on the scope. Pass a selector such as `Rename::id` to `updateItem`. |
| `RemoteOutcome.Acknowledged` | `MutationConfirmation.Acknowledged` retains the optimistic edit and returns `Unit`. |
| `RemoteOutcome.Updated(value)` | `MutationConfirmation.updated(value)` returns the confirmed value. Pass `returning = …` for another output. |
| `remote` or `remoteItem` with `MutationApplication` | Use `scope.remote` for an endpoint followed by a full refresh. Remove the manual application and duplicate reload. For an optimistic item change use `updateItem` with confirmation. |
| Switching on `MutationResult` | Read the declared output directly. Handle a thrown operation failure separately from `bucket.error`. |

A failure before confirmation rolls back the owned optimistic edit. When a successful endpoint's refresh fails, the operation still returns its output. The bucket exposes the refresh failure through `error`. If writing an optimistic confirmation fails, the confirmed value stays visible, the write failure is logged and the bucket requests remote validation on the next automatic load. **Retry the load only.** Repeating the endpoint could repeat the change.

## Choose between validation and reset

- [Mark a remote bucket stale](../README.md#mark-a-bucket-stale) when the current snapshot can stay on screen. `markStale()` keeps the cursor and schedules no work. The next automatic load validates remotely.
- [Use an invalidation key](../README.md#reset-on-invalidation) when the snapshot should disappear. Remove `invalidations = events` from local sources. Pass `invalidationKey = generation` to `Bucket` for memory, custom stores and local or remote pages. If the application receives events, increment a `MutableStateFlow` generation in its event handler or call `reset()` directly.
- A local page query drops rows and cursor without touching the database. A custom store still handles `Reset` and returns `Availability.Unavailable` whether it keeps or deletes rows.

```kotlin
val generation = MutableStateFlow(0)
val local = LocalSource.read(database::readProfile, database::writeProfile)
val profile = Bucket(local, invalidationKey = generation)
generation.value++ // Clear immediately on the next read, even before the collector runs.
```

In `0.0.9`, a reset waited for an active write before clearing memory and could restore the old publication on failure. In `0.0.10`, memory clears immediately and stays clear even if cleanup fails. A later load can still read retained rows. For an account change, isolate storage by account or pause new work and await `reset()` successfully before reusing the bucket.

## Share a domain view

[Map the concrete bucket or partition](../README.md#map-a-bucket-to-a-domain-model) before narrowing its type. Keep the view to share its lazy conversion and one cache per selected key. The repository owns the original queue, storage, refresh and reset. An equal but distinct stored instance replaces the optimistic instance on the next mapped read without notifying existing observers twice.

Use `mapInput` and `mapOutput` on an individual bound call to adapt the editor's types independently of the snapshot. See the [JVM repository](../tests/consumer/network/src/main/kotlin/Network.kt) and [Android editor](../tests/consumer/app/src/main/kotlin/Screen.kt). Compositions share loads across original and mapped inputs. Relationship selectors run on the mapped items. A full remote refresh invalidates related lookups even when the root still compares equal.

## Update composition inputs

Replace `loads = false` with `loadForwarding = LoadForwarding.Skip`. Omit `loads = true` to keep the default. Choose [`LoadForwarding.IfUnavailable`](../README.md#choose-when-to-forward-loads) when a refresh should load only missing data. Plain `.optional()` forwards errors. Use [`.optional(ignoringErrors = true)`](../README.md#choose-which-errors-to-report) to keep one input’s failures out of the composition. Rebuild modules that call `Input(source)` or `.optional()`.

## Kotlin and Swift

Starting with `0.0.9`, Kotlin uses the Swift beta number as its patch number. Kotlin `0.0.11` pairs with [Swift 3.0.0-beta.11](https://github.com/mtzaquia/continuum/tree/v3.0.0-beta.11). The Kotlin library targets Android, JVM and Kotlin/Native for iOS. The Swift package has its own distribution and API.

- Use imported extension properties for named calls, `where` constraints for multiple capabilities and `IdentifiedList` with an explicit selector for ID lookup.
- `snapshots` exposes conflated state, including idle. `updates` skips initial idle and preserves reset boundaries. Declare [composition inputs](../README.md#derived-values-and-relationships) explicitly and use `Input(stateFlow)` for observable preferences.
- Kotlin reads a `StateFlow` key synchronously and observes it in the bucket scope. Swift uses an observable key closure. Close the owner and cancel lifecycle scopes explicitly. [Diagnostics](../README.md#diagnostics) use standard output.

## Kotlin release history

| Version | Changes |
| --- | --- |
| [0.0.11](../CHANGELOG.md#0011) | Choose when to forward loads and which optional inputs report errors. |
| [0.0.10](https://github.com/mtzaquia/continuum-kmp/tree/v0.0.10) | Bucket keys replace local invalidation flows. Resets clear immediately, revoke queued edits and discard old results across mapped views, compositions and relationships. |
| [0.0.9](https://github.com/mtzaquia/continuum-kmp/tree/v0.0.9) | Relationship resolvers run on background workers. Distinct IDs can resolve concurrently, with errors selected in root order. |
| [0.0.3](https://github.com/mtzaquia/continuum-kmp/tree/v0.0.3) | Added bound mutations, optional code generation, mapped views, explicit validation, custom store invalidation and operation tracing. Storage and endpoint callbacks run on background workers. |
| [0.0.2](https://github.com/mtzaquia/continuum-kmp/tree/v0.0.2) | Added Maven publications for Android, JVM 17 and Kotlin/Native, with standalone JVM and Android consumers. |
| [0.0.1](https://github.com/mtzaquia/continuum-kmp/tree/v0.0.1) | Initial Kotlin prerelease with shared buckets, pagination, mutation plans, partitions and compositions. |
