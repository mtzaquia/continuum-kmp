# Continuum for Kotlin

Continuum shares a current snapshot between readers. A bucket can read local storage, refresh from a service, page through results and apply typed edits. Observers stay subscribed across load failures and resets.

Use Continuum from Kotlin on Android, the JVM and ARM64 iOS devices and simulators. The [Swift package](https://github.com/mtzaquia/continuum) is distributed separately.

- [Start with a bucket](#start-with-a-bucket) and [choose capabilities](#choose-capabilities).
- [Load and persist data](#loading-and-persistence), [reset on invalidation](#reset-on-invalidation) and [page through collections](#pagination-and-indexed-snapshots).
- [Declare typed edits](#typed-mutations), [map domain models](#map-a-bucket-to-a-domain-model) and [combine live inputs](#derived-values-and-relationships).
- [Migrate from 0.0.2 and review Kotlin release history](docs/migrating-from-0.0.2.md) or [see unreleased changes](CHANGELOG.md#unreleased).

## Installation

Use `0.0.10` for the runtime and optional Gradle plugin. The Kotlin patch number matches the Swift beta number. Kotlin `0.0.10` pairs with [Swift `3.0.0-beta.10`](https://github.com/mtzaquia/continuum/tree/v3.0.0-beta.10).

Upgrading from `0.0.9` or `0.0.3`? Move invalidation from local sources to [bucket keys](#reset-on-invalidation) and rebuild modules that call bucket factories. The [migration guide](docs/migrating-from-0.0.2.md) covers changes since `0.0.2`.

Continuum publishes to a public Maven repository hosted on GitHub. Downloads require no credentials. Android requires API 23 or newer. Target JVM 17 or later for Android and Kotlin/JVM modules.

### Gradle

For [generated mutation calls](#generate-mutation-calls), apply the plugin in the module that defines the operations. For the runtime alone, follow the dependency instructions below. Both use the same Maven repository.

Add the repository alongside your existing repositories in `settings.gradle.kts`.

```kotlin
dependencyResolutionManagement {
    repositories {
        google()
        mavenCentral()
        maven("https://raw.githubusercontent.com/mtzaquia/continuum-kmp/refs/heads/zaquia/maven") {
            content { includeGroup("io.github.mtzaquia") }
        }
    }
}
```

In an Android or Kotlin/JVM module's `build.gradle.kts`, add the dependency below. Gradle selects the Android AAR or JVM JAR for the consuming module.

```kotlin
dependencies {
    implementation("io.github.mtzaquia:continuum:0.0.10")
}
```

For Kotlin Multiplatform, add the same dependency to `commonMain`.

```kotlin
kotlin {
    sourceSets.commonMain.dependencies {
        implementation("io.github.mtzaquia:continuum:0.0.10")
    }
}
```

### Generate mutation calls

The optional plugin adds the matching Continuum runtime and processor and applies KSP. Use it in the module that owns the mutation sets. The [example build](tests/consumer) uses Kotlin 2.5.0 and Android Gradle Plugin 9.4.1. The plugin brings Kotlin Gradle Plugin 2.5.0 and KSP 2.3.16 onto the build classpath.

Keep the dependency repository above. Gradle looks up plugins separately, so add the same repository to `pluginManagement` at the top of `settings.gradle.kts`. Allow both groups so Gradle can find the plugin marker and its implementation.

```kotlin
pluginManagement {
    repositories {
        google()
        mavenCentral()
        gradlePluginPortal()
        maven("https://raw.githubusercontent.com/mtzaquia/continuum-kmp/refs/heads/zaquia/maven") {
            content {
                includeGroup("io.github.mtzaquia.continuum")
                includeGroup("io.github.mtzaquia")
            }
        }
    }
}
```

In the owning module's `build.gradle.kts`, add one line alongside your existing Kotlin or Android plugin. Omit the separate Continuum dependency in this module.

```kotlin
plugins {
    id("io.github.mtzaquia.continuum") version "0.0.10"
}
```

Annotate the class with [`@MutationSet`](#typed-mutations). Use `commonMain` in a multiplatform module or `main` in a JVM or Android module. Other modules import the generated properties like ordinary Kotlin extensions. The plugin exposes Continuum through `api` for KMP, Android libraries and JVM modules with `java-library` applied first.

For a local checkout, run `./gradlew publish` and point **both** repositories at the absolute path of `build/repo`. The [consumer settings](tests/consumer/settings.gradle.kts) do this with a relative path.

### Maven

For a JVM project, add the repository and the JVM artifact to `pom.xml`.

```xml
<repositories>
  <repository>
    <id>continuum</id>
    <url>https://raw.githubusercontent.com/mtzaquia/continuum-kmp/refs/heads/zaquia/maven</url>
  </repository>
</repositories>
<dependencies>
  <dependency>
    <groupId>io.github.mtzaquia</groupId>
    <artifactId>continuum-jvm</artifactId>
    <version>0.0.10</version>
  </dependency>
</dependencies>
```

## Start with a bucket

Call suspending operations from a coroutine. This example needs only the runtime.

```kotlin
import com.mtzaquia.continuum.*

suspend fun checkNickname() {
    Bucket(LocalSource.memory<String?>(initialValue = null)).use { nickname ->
        check(nickname.isLoaded)
        check(nickname.value.getOrElse { "guest" } == null)
        nickname.reset()
        check(nickname.value.getOrElse { "guest" } == "guest")
    }
}
```

[Availability](src/commonMain/kotlin/Update.kt) distinguishes a successful nullable result from a missing snapshot. Use `getOrElse` for a fallback only when unavailable, `getOrNull()` when either case can be null, and `get()` to throw `UnavailableException` on a missing value. A seed becomes the first value. Reset clears it permanently for that bucket.

After `load()` returns, read `bucket.value` and `bucket.error`. A failed read, fetch or snapshot write sets `error` and keeps the last successful value available. The caller can retry with the appropriate load policy. Use `bucket.snapshots.value` to read both fields from one publication, or collect `snapshots` in a separate coroutine.

```kotlin
val messages = Bucket(RemoteSource.snapshot { listOf("hello") })
val observer = scope.launch {
    messages.snapshots.collect { update ->
        when (val value = update.value) {
            Availability.Unavailable -> println("No messages loaded")
            is Availability.Available -> println(value.value.size)
        }
        update.error?.let { println("Could not load messages") }
    }
}
messages.load()
// When the screen leaves
observer.cancel()
messages.close()
```

- `snapshots` is a read-only `StateFlow<Update<T>>`. Each collector starts with the latest state, including idle. Equal updates are skipped and slow collectors can skip intermediate values.
- `updates` mirrors Swift iteration. It skips initial idle and preserves a reset boundary before a replacement even if state changes coalesce. It buffers published updates for active collectors without a fixed limit. Cancel idle collectors to release their backlog.
- `isLoading` and `loading` expose full snapshot progress separately. Paginated buckets also expose `pagination` and `paginationStates`.

Collecting a flow never starts a load. An idle bucket and a bucket that has exhausted its pages both report `hasNextPage == false`. Use `isLoaded` to check for an available snapshot.

## Choose capabilities

Accept the narrowest interface your caller needs. A refresh button can take `RemoteLoading` without knowing the payload. A composition and a bucket can both supply `Source<T>`.

| Interface | What the caller can do |
| --- | --- |
| `Source<T>` | Observe the snapshot, error and progress, look up identified items and call `load()`. |
| `LocalLoading` | Select `LoadPolicy.Automatic` or `Local` on a local-only bucket. |
| `RemoteLoading` | Select a load policy or call `markStale()` to request validation on the next automatic load. |
| `Paginating` | Read `pagination`, collect `paginationStates` and call `loadNext()`. |
| `Mutating<M>` | Call named operations such as `posts.create(draft)` or save `posts.create` for later. |
| `Resetting` | Call `reset()` without access to the snapshot. Subscribers stay connected. |

Use Kotlin's `where` clause when an action needs several capabilities on the same instance.

```kotlin
suspend fun refresh(target: RemoteLoading) {
    target.load(LoadPolicy.Remote)
}

suspend fun <Feed> loadMore(feed: Feed)
    where Feed : Source<List<String>>, Feed : Paginating {
    if (!feed.isLoaded) feed.load()
    else if (feed.pagination.hasNextPage) feed.loadNext()
}
```

For a stored property that needs both observation and paging, use `PaginatedSource<T>`. Keep `close()` with the owner.

Every bucket implements `Resetting`. A session can hold a `List<Resetting>` containing buckets with different snapshot types. Reset can change persistent storage and can throw. Expose `Source<T>` to screens that only need to read and load. A composition reflects resets of its inputs and has no reset operation of its own.

### Choose a provider

[Bucket factories](src/commonMain/kotlin/Buckets.kt) infer a type from the configured sources. Only factories with a `mutations` builder expose `Mutating<M>`. Each bucket implements one explicit loading interface. A remote-backed bucket also uses `RemoteLoading` for cache reads.

| Provider | Inferred type | Cursor owner |
| --- | --- | --- |
| `LocalSource.memory` or `read` | `LocalBucket<T>` | None |
| `LocalPageSource.initial` or `identified` | `LocalPaginatedBucket<T>` | Local query |
| `RemoteSource.snapshot` | `RemoteBucket<T>` | None |
| `RemoteSource.initial` or `identified` | `RemotePaginatedBucket<T>` | Remote feed |

Adding mutations gives the corresponding mutable type, for example `MutableRemoteBucket<T, M>`. Prefer inference for the owner. For an explicit type, use the concrete type in the table or `PaginatedSource<T>` for an observing feed. Widening to `Bucket<T, LoadingKind.RemotePaginated>` preserves the policy and paging extension calls but hides the `RemoteLoading` and `Paginating` interfaces from the compiler.

A [Partitioned](src/commonMain/kotlin/Partitioned.kt) factory creates one stable instance per key. Each bucket loads and resets independently. Keys remain retained for the container's lifetime.

```kotlin
val profiles = Partitioned { account: String ->
    Bucket(RemoteSource.snapshot { fetchProfile(account) })
}
val refreshers: Partitioned<String, RemoteLoading> = profiles
val resetters: Partitioned<String, Resetting> = profiles
refresh(refreshers["work"]) // Same instance as profiles["work"].
resetters["personal"].reset()
```

## Loading and persistence

Every bucket owns one writable local source. The default uses the published value as its in-memory store. Pass an [invalidation key](#reset-on-invalidation) to the bucket to clear its snapshot when a session changes. For persistent storage, return the actual committed value on write. Writes must be atomic, including on failure.

```kotlin
val local = LocalSource.read(
    database::readProfile, // Returns Availability<Profile>
    write = { request ->
        when (request) {
            is LocalWrite.Replace -> database.commitProfile(request.value)
            LocalWrite.Reset -> Availability.Unavailable // Keep database rows.
        }
    },
)
val remote = RemoteSource.snapshot(staleAfter = 5.minutes) { api.profile() }
val profile = Bucket(remote, local)
profile.load()
```

Import `kotlin.time.Duration.Companion.minutes` for the duration above.

- Automatic loading reuses a fresh publication. An empty bucket checks storage first, then fetches on a miss or when validation is due. A local read failure ends the attempt. A stale published snapshot refreshes directly from remote. An interval of zero validates every automatic load. Omitting it disables time-based validation.
- `LoadPolicy.Local` explicitly rereads the store. A hit can publish during a remote refresh and preserves a remote error. A miss clears the publication. A late read cannot overwrite a commit or page.
- `LoadPolicy.Remote` skips the local read. Remote loads publish the value returned by the store. A refresh joins an active snapshot fetch or starts a new fetch after a pending commit. A snapshot write returning an unexpected availability sets `error` to `InconsistentStoredAvailability`.

[Loading](src/commonMain/kotlin/Loading.kt) coalesces overlapping reads of the same kind. Cancelling a caller ends its wait promptly. A snapshot load returns normally in the cancelled coroutine, and a page wait throws `CancellationException`. Work that already started can still publish even when every caller leaves. Cancelled queued requests leave without starting a fetch. Custom composition inputs must cooperate with cancellation. Call `currentCoroutineContext().ensureActive()` before doing further work if needed. A superseded snapshot load also returns normally.

If a snapshot source throws `CancellationException` during a read, fetch or write, the bucket keeps its current value and error without emitting an update. A cancelled read stops the load before remote fallback.

A forced refresh can supersede an in-flight page. Reserved writes finish before competing edits or forced refreshes proceed. See [reset ordering](#reset-on-invalidation) for the exception during invalidation. Avoid awaiting a queued operation on the same bucket from a source or mutation callback.

### Callback dispatch and ordering

Continuum starts the following suspending callbacks on `Dispatchers.Default`, including when a UI coroutine initiates the operation.

- Remote snapshot fetches and the first and next page of a local or remote query
- Custom store reads and writes, including optimistic writes, confirmations, rollback writes and resets
- `remote` endpoints and the confirmation callbacks of `update`, `updateValue` and `updateItem`
- The suspending lookup passed to `resolving`

Use suspending clients. For blocking APIs, switch to an appropriate I/O dispatcher inside the callback. A callback can resume on another worker after suspension. Keep UI access on the UI dispatcher and use thread-safe clients when several buckets share a service or store.

Each bucket serializes its storage callbacks across suspension. Its mutation queue waits for the endpoint and any required refresh before the next edit. A reset starts a new queue and prevents older responses from publishing. Cancellation can stop a pending callback. If a write or endpoint already succeeded, the bucket still accounts for that result during confirmation or rollback.

Synchronous edit functions and mutation input and output transforms run in the invoking coroutine. Keep them short. The bucket coordinates publication and rollback under its state lock. It has no dependency on `Dispatchers.Main`.

### Reset on invalidation

Pass a `StateFlow` to `Bucket(invalidationKey = …)`. The first value establishes the key and keeps any seed. A different value clears the bucket without reloading. Each bucket observes its key while idle and checks `value` synchronously on reads, before starting work and before accepting results.

```kotlin
import kotlinx.coroutines.flow.MutableStateFlow

val generation = MutableStateFlow(0)
val name = Bucket(LocalSource.memory("Alice"), invalidationKey = generation)
val title = Mapped(name) { "Welcome, $it" }

check(title.isLoaded)
generation.value++
check(!title.isLoaded) // No delay or collection needed.
name.close()
```

For a larger state flow, select a field with `invalidationKey = session.invalidationKey { it.accountId }`. The selector reads the current state directly. Keep it cheap, pure and thread-safe. A nullable ID works. Equal keys keep warm mappings and produce no update. Use immutable values and advance a generation on sign-out if a person can sign back in with the same ID. A change from A to B and back to A between samples may be missed.

Mapped views share their owner's key. Each selected partition observes its own key. Built-in composition inputs check keys through nested and optional inputs. Relationship lookups from a previous session are discarded even if the same IDs appear again.

1. When the bucket starts a reset or detects a changed key, it immediately clears the snapshot, error, freshness interval and cursor. It cancels old reads and fetches and releases callers waiting for them. Snapshot loads return normally and `loadNext()` throws `CancellationException`. Queued mutations are cancelled immediately. A running endpoint can return its output, but late results cannot publish or start a refresh.
2. Reserved writes finish in order. If an interrupted optimistic edit reached storage, the bucket first tries to undo it. A custom store receives `LocalWrite.Reset` or `PaginatedLocalWrite.Reset`. It can keep or delete rows and must return `Availability.Unavailable` either way.
3. New loads and mutations wait for cleanup, then follow their usual policies even if cleanup failed. A second reset takes over pending cleanup. A load that detects the change waits for cleanup and then runs. Reset itself starts no reload.

An explicit `reset()` throws on failure. After automatic cleanup fails, the bucket keeps observing the key. A later change or explicit reset can retry. In both cases memory stays empty and `bucket.error` stays clear. Cancellation before reset starts leaves the bucket untouched. Cancellation after clearing cannot restore the snapshot or undo a committed reset.

A later `load(LoadPolicy.Local)` or automatic load can read retained rows, including after a failed deletion. For account changes, [partition by account](#choose-a-provider) and stop sending work for the old account. If reusing a bucket, await `reset()` and handle any failure before allowing new loads.

### Mark a bucket stale

When a change notification tells you a profile may be out of date, call `markStale()` on its remote-backed bucket. This synchronous call preserves the current value, error and page cursor. It starts no work and emits no update.

```kotlin
profiles["work"].markStale()
// Later, when the screen needs the profile again
profiles["work"].load()
```

The next automatic load validates remotely even without a `staleAfter` interval. If a snapshot fetch was already running when you marked the bucket, it may still publish. Automatic and remote callers arriving after the mark wait for it and share a fresh fetch.

Local reads, subsequent pages, optimistic edits and failed refreshes keep the mark. A successful full refresh or reset clears only marks made before it started. Custom `RemoteLoading` implementations must provide `markStale()`.

## Pagination and indexed snapshots

A local query can supply pages directly. Return `Page(messages, cursor)` when another page is available and `Page(messages)` at exhaustion. A nullable cursor also works.

```kotlin
val messages = Bucket(
    local = LocalPageSource.initial({ database.messages(limit = 50) }) { cursor ->
        database.messages(before = cursor, limit = 50)
    },
    invalidationKey = generation,
)
messages.load()
messages.loadNext()
messages.load(LoadPolicy.Local) // Restart at page one
```

Automatic loads reuse the accumulated rows. Both explicit local loads and `CompositionLoadPolicy.RemoteWhenAvailable` restart the query. A failed restart preserves the rows and cursor. Reset and invalidation discard the loaded rows and cursor in memory without writing to the database. The next load starts at page one. Persist edits explicitly in a mutation handler if they should change the database. Use `LocalPageSource.identified` to merge by ID, or pass `append` to `initial` for nested collections.

A local query and a remote fetch cannot both own a cursor. When a remote feed owns the cursor, use `PaginatedLocalSource` to cache its pages.

Use a regular `List` to retain duplicates or an [IdentifiedList](src/commonMain/kotlin/IdentifiedList.kt) for stable IDs. Both `RemoteSource.identified` and `LocalPageSource.identified` accept ordinary list pages and a single ID selector.

```kotlin
data class Post(val id: Int, val title: String)

val pages = RemoteSource.identified(
    Post::id,
    { Page(listOf(Post(7, "Draft")), 2) },
    next = { Page(listOf(Post(7, "Published"))) },
)
val posts = Bucket(pages)
posts.load()
posts.loadNext()
check(posts[7].get().title == "Published")       // ID
check(posts.value.get()[0].title == "Published") // Position
```

Repeated IDs retain their first position and take their latest value. Use `items.lookup(id)` or `bucket[id]` for availability-aware lookup, including nullable items. `items.byId(id)` is a nullable convenience.

You can also pass the source inline to an editable bucket. If the ID selector and edit key disagree, Kotlin can infer a common supertype. Declaring `val pages` separately as above fixes the ID type before the compiler checks the edit. For loaders that already return indexed pages, use `RemoteSource.initial` or `LocalPageSource.identified` without a selector.

The first remote page establishes freshness. Later pages advance the cursor without renewing that interval. `loadNext()` waits for an automatic initial load or a remote refresh, then checks the cursor. A failed initial load leaves no cursor, so the page caller gets `InitialPageNotLoaded`. A failed refresh leaves an existing cursor usable. After exhaustion, `loadNext()` returns immediately.

Handle page fetch and write failures at the `loadNext()` call site. A failed page keeps its cursor for retry. Both failure and success leave the snapshot load error unchanged. Cancellation and supersession of a page throw `CancellationException`.

For a nested list, specify the merge explicitly. This keeps sibling fields from the first page.

```kotlin
data class Feed(val title: String, val posts: List<Post>)
val storage = PaginatedLocalSource.memory<Feed> { current, page ->
    current.copy(posts = current.posts + page.posts)
}
```

For a remote feed, use `Bucket(pages, PaginatedLocalSource.read(database::readPosts, database::writePosts), invalidationKey = generation)`. Handle `PaginatedLocalWrite.InitialPage`, `NextPage`, `Replace` and `Reset`, returning the entire committed snapshot. Both store kinds distinguish `Replace(Available(null))` from `Replace(Unavailable)` (explicit removal). A reset may retain or clear data and must return `Unavailable`. The bucket restores a persisted optimistic edit before sending reset.

## Typed mutations

Group operations in a class. The bucket constructs it once, and each [mutation](src/commonMain/kotlin/Mutation.kt) stays bound to that bucket. The [optional plugin](#generate-mutation-calls) generates an extension property for each visible operation. With the runtime alone, [declare the names you need](#expose-named-operations). The same names work on the original bucket, a mapped view, a selected partition and a caller holding only `Mutating<PostEdits>`.

This example uses the indexed `pages` above and a service whose `create` and `rename` functions return `Post`. For a complete example with injected service calls, see [the migration guide](docs/migrating-from-0.0.2.md#replace-mutation-plans-with-bound-calls).

```kotlin
data class Rename(val id: Int, val title: String)

@MutationSet
class PostEdits(scope: RemoteMutationScope<IdentifiedList<Int, Post>>) {
    val create by scope.remote { draft: String -> api.create(draft) }

    val rename by scope.updateItem(
        Rename::id,
        edit = { post, input -> post.copy(title = input.title) },
    ) { input ->
        val saved = api.rename(input.id, input.title)
        MutationConfirmation.updated(saved, returning = saved.id)
    }
}

val editable = Bucket(pages, mutations = ::PostEdits)
editable.load()
val created: Post = editable.create("Draft")
val id: Int = editable.rename(Rename(7, "New title"))
val create: Mutation<String, Post> = editable.create
```

### Expose named operations

Place `@MutationSet` on a public or internal top-level or nested class without `inner`. The processor generates extensions in the class's package for declared public and internal non-null `val` properties of type `Mutation<I, O>`. Inputs and outputs can be nullable. Internal declarations stay internal.

For the runtime alone, omit `@MutationSet` and write the extensions alongside the set.

```kotlin
val Mutating<PostEdits>.create get() = mutation(PostEdits::create)
val Mutating<PostEdits>.rename get() = mutation(PostEdits::rename)
```

Import the extension properties when calling them from another package. To select a call explicitly, use `val create = editable.mutation(PostEdits::create)`. Binding is synchronous from any thread, including through a mapped view or a `Mutating` reference. It starts no load, edit or endpoint. The selector runs immediately on the calling thread, so use stored `val` declarations and avoid side effects in getters. A saved call retains the bucket and joins its current queue on invocation, even after reset. See [callback dispatch and ordering](#callback-dispatch-and-ordering).

A wrapper can forward the whole set using `class PostEditor(posts: Mutating<PostEdits>) : Mutating<PostEdits> by posts`. For one operation, pass `editable.create`. A read-only `Source<T>` has no mutation access.

Prefer a distinct name such as `resetDraft`. If a set declares a `reset` edit with `Unit` input, `bucket.reset()` clears a bucket that exposes `Resetting`. Through `val editor: Mutating<Edits> = bucket`, `editor.reset()` invokes the edit. Use `bucket.mutation(Edits::reset)()` to select the edit explicitly.

### Handle results and failures

Declaring an operation with `by` gives diagnostics its property name, such as `rename`. Using `=` keeps the same call syntax and logs the generic name `mutate`.

- `remote` runs the endpoint, then waits for a full refresh from the first page. If the refresh fails, the caller still receives the endpoint output. Check `bucket.error` for the load error. The previous snapshot and cursor remain usable. The bucket stays stale, so the next automatic load retries only the refresh.
- `updateItem` edits one entry optimistically. The endpoint receives the original input. A missing entry or snapshot skips the edit and still lets the endpoint return an output. Optimistic confirmations do not trigger a refresh.
- `MutationConfirmation.updated(saved)` publishes and returns the server value. Supply `returning = ...` to choose another output, including `Unit`. `MutationConfirmation.Acknowledged` keeps the optimistic value and returns `Unit`.
- If saving a confirmation fails, the call still returns its output. The bucket logs the write failure, keeps the confirmed value and load error, and marks itself stale. The next automatic load retries the refresh without repeating the endpoint. Explicit reads cannot overwrite an unsaved confirmation. Paging retries the write before merging.

For local or remote buckets, `MutationScope` provides local edits. A builder returning a single operation exposes it as `mutate`.

```kotlin
val counter = Bucket(LocalSource.memory(0)) {
    updateValue { count, delta: Int -> count + delta }
}
counter.mutate(2)
check(counter.value.get() == 2)
```

`updateValue` preserves an available nullable result. Use `update` to return `Availability.Unavailable` for explicit removal. `noChange<Unit>()` completes without editing. Call operations with a `Unit` input using empty parentheses. Only `RemoteMutationScope` provides endpoint callbacks.

Operations on one bucket run in order, including the refresh after a successful endpoint. Failures before confirmation throw and roll back any owned edit and completed optimistic write. Reset revokes older work, while an endpoint already in progress can still return its output. See [reset ordering and failure](#reset-on-invalidation).

## Map a bucket to a domain model

The [shared module](tests/consumer/network/src/main/kotlin/Network.kt) owns `Repository.profile`, its loading and rename endpoints, and the `ProfileDTO` type. It annotates `ProfileEdits` with `@MutationSet` to generate `Mutating<ProfileEdits>.rename`. The [app](tests/consumer/app/src/main/kotlin/Screen.kt) imports `sample.rename` and keeps one [mapped view](src/commonMain/kotlin/Mapped.kt) and one adapted operation for the lifetime of the editor.

```kotlin
data class Profile(val name: String)
data class Rename(val name: String)

private fun ProfileDTO.toProfile() = Profile(name)

class ProfileEditor(repository: Repository) {
    private val mapped = Mapped(repository.profile, ProfileDTO::toProfile)
    val profile: Source<Profile> get() = mapped
    val rename: Mutation<Rename, Profile> = mapped.rename
        .mapInput(Rename::name)
        .mapOutput(ProfileDTO::toProfile)
}
```

Create the editor once with the shared repository. The screen only needs the domain types.

```kotlin
val editor = ProfileEditor(repository)
editor.profile.load()
val saved = editor.rename(Rename("Sam"))
check(editor.profile.value.get() == saved)
```

The example endpoint confirms the new name. An edit through `repository.profile.rename` also reaches the editor. Resetting the bucket clears the view and leaves the saved operation usable. The repository owns `close()`.

- The first reader converts an available snapshot synchronously. Reads and collectors share the result. An available `null` reaches the transform. An unavailable snapshot skips it. Keep the transform pure, thread-safe and nonthrowing. Use a composition for additional inputs or a conversion that can fail.
- A failed refresh keeps the cached result and updates the error. A replacement invalidates the cache even when equal. If storage returns an equal but distinct instance after an optimistic edit, the next read uses the stored instance. Existing collectors receive no duplicate update.
- The mapped view exposes the original mutations. `mapInput` converts arguments before queuing. `mapOutput` converts successful results independently of the snapshot. An endpoint can return a different value from the one in storage. Both adapters also work directly on a bucket's mutations.

### Map partitions and pages

Map the concrete bucket or partition before narrowing to `Source`. For a repository with a `profiles` partition, keep `val profiles = Mapped(repository.profiles, ProfileDTO::toProfile)` to share one lazy view per accessed key. Resetting `profiles[id]` resets that key's original bucket and releases its cached result independently of the other keys.

The `editable` feed above already owns loading, paging and edits. After each successful append the next read converts the whole merged collection. A failed page preserves the cached collection and cursor for retry.

```kotlin
data class Card(val id: Int, val label: String)
fun Post.card() = Card(id, title)

val cards = Mapped(editable) { posts ->
    IdentifiedList(posts.map(Post::card), Card::id)
}
cards.load()
val card: Availability<Card> = cards[7]
if (cards.pagination.hasNextPage) cards.loadNext()
```

## Derived values and relationships

[Composition](src/commonMain/kotlin/Composition.kt) accepts buckets, other compositions and external `Source` implementations directly. Wrap a `StateFlow` in `Input` to mix in changing preferences. Use a lifecycle-owned coroutine scope for lookups and collectors.

```kotlin
val suffix = MutableStateFlow("posts")
val summary = Composition(posts, Input(suffix)) { items, label ->
    "${items.size} $label"
}
summary.load(CompositionLoadPolicy.RemoteWhenAvailable)
println(summary.value)
summary.error?.let { println("Could not load the summary") }
summary.close()
```

Required inputs must be available before the transform runs. Use `source.optional()` to supply null when absent. For more than three inputs, group two with `a.combine(b)`. Either side can change while the other retains its latest value.

### Choose which errors to report

By default, `.optional()` forwards errors just like a required input. In the [unreleased API](CHANGELOG.md#unreleased), use `.optional(ignoringErrors = true)` when a failure should stay local to that source. For example, an author list can show names even when the avatar service is offline.

```kotlin
val pictures = Input(avatars, loadForwarding = LoadForwarding.IfUnavailable)
    .optional(ignoringErrors = true)
val rows = Composition(authors, pictures) { names, images ->
    names.map { name -> name to images?.get(name) }
}
rows.load()
```

If the first request fails, `images` is null, `avatars.error` still reports the failure and the next `rows.load()` can retry. If a refresh fails with cached avatars, the transform keeps receiving those images. The [example](tests/consumer/shared/src/jvmTest/kotlin/SharedTest.kt) also shows recovery. Use `avatars.optional(ignoringErrors = true)` for default load forwarding. A nullable source still supplies a single nullable value.

The option filters only that input's errors from the composition and its updates. Ignoring a child composition omits all its underlying errors. Other paths to the same source still report failures. The remaining errors appear in declaration order, followed by any error from the transform. The default `CompositionError` groups them. A custom `mapFailures` runs only when errors remain.

### Choose when to forward loads

`loadForwarding` is [unreleased](CHANGELOG.md#unreleased). For [0.0.10](https://github.com/mtzaquia/continuum-kmp/blob/v0.0.10/README.md#derived-values-and-relationships), use `Input(source, loads = false)` for observation only.

A dashboard can refresh posts, fetch a profile only when missing and observe preferences loaded elsewhere. All three inputs keep observing values and errors.

```kotlin
val dashboard = Composition(
    posts,
    Input(profile, loadForwarding = LoadForwarding.IfUnavailable).optional(),
    Input(preferences, loadForwarding = LoadForwarding.Skip),
) { items, user, settings ->
    Dashboard(items, user, settings)
}
dashboard.load(CompositionLoadPolicy.RemoteWhenAvailable)
```

| Forwarding rule | What happens when the composition loads |
| --- | --- |
| `LoadForwarding.Always` (default) | Pass along every request. An automatic load can still reuse fresh data. Passing a source directly uses this rule. |
| `LoadForwarding.IfUnavailable` | Pass along the requested policy only when the source has no snapshot. |
| `LoadForwarding.Skip` | Leave loading to another caller. A required input still needs a value before the transform can run. |

`IfUnavailable` checks the source on each request, before `.optional()` supplies a fallback. A nested composition uses its own output. Stale data, a value retained after a refresh error, an empty collection and an available `null` all skip even a forced refresh. After a failed first load, reset or invalidation, the next request can load the source again.

A skipped input leaves other paths free to load the same source. Participating paths share one load per request, including paths through mapped buckets and nested compositions.

### Forward a policy to a custom source

Built-in buckets and compositions receive the requested policy. A participating custom `Source` receives plain `load()` for every policy, even `CompositionLoadPolicy.Local`. To handle the policy explicitly, pass a `StateFlow<Update<T>>` and a callback.

```kotlin
val input = Input(id = repository, update = repository.snapshots) { policy ->
    repository.refresh(policy)
}
```

Use the same object as `id` to share one load across inputs. Separate inputs load independently by default. A local policy alone cannot prevent network access in a custom callback or a relationship resolver.

### Resolve relationships

```kotlin
val resolved = posts.resolving(scope, Post::id) { id -> api.comments(id) }
val rows = Composition(resolved) { pair ->
    pair.root.map { post -> post.title to pair.related[post.id] }
}
rows.load()
```

[Relationships](src/commonMain/kotlin/Relationships.kt) run the resolver on `Dispatchers.Default`. Lookups for distinct IDs can overlap, so use a concurrency-safe client. A repeated ID shares one lookup. For a mapped collection, `cards.resolving(scope, Card::id) { id -> api.comments(id) }` selects IDs from the converted cards.

With `Input(posts, loadForwarding = LoadForwarding.Skip).resolving(scope, Post::id) { id -> api.comments(id) }`, the rule applies only to loading posts. Observed IDs still trigger lookups, and `rows.load()` can retry failed lookups without refreshing posts.

The supplied scope owns the lookups. Cancelling one waiting load leaves shared work running. Removing an ID evicts its lookup. A reset clears the relationship, and a full remote refresh invalidates the cache even when the root still compares equal.

A pending replacement keeps the last complete pair visible. If multiple lookups fail, the error comes from the first failing ID in root order, regardless of completion order. Reloading retries failed IDs and reuses successful lookups for the same root.

Use [`resolved.optional(ignoringErrors = true)`](#choose-which-errors-to-report) to omit both root and lookup errors from this input. The relationship still retries failed lookups when you load it again.

Composition still serializes its synchronous transform and publication under its own lock. Kotlin provides no UI thread guarantee for transforms. Keep them free of UI work and collect the resulting snapshots on the UI dispatcher when updating a screen.

Close compositions when observation ends. Close a bucket to stop its background loads and invalidation collector. Reset keeps subscriptions alive. Cancel the supplied relationship scope when its owner ends. Treat snapshots as immutable.

## Build and verify

Use the Gradle wrapper with JDK 21 or later and Android SDK 37. The iOS tasks require Xcode and an ARM64 Mac.

```sh
./gradlew jvmTest testAndroidHostTest assembleAndroidMain
./gradlew iosSimulatorArm64Test compileKotlinIosArm64
./gradlew checkApi checkLifetime -I tests/api/check.gradle.kts
```

The [shared tests](src/commonTest/kotlin) exercise direct buckets and identity-mapped views with the same [scenario runner](src/commonTest/kotlin/BucketForm.kt). The JVM lifetime checks verify that reset and cancellation release retained values. The optional API check compiles [consumer code](tests/api/Accepted.kt) against the Android library with no access to internal declarations. It also checks that the compiler rejects every marked misuse in [Rejected.kt](tests/api/Rejected.kt).

To verify the publication, build a file-based Maven repository in `build/repo`, then run the [standalone consumer](tests/consumer). Its JVM and multiplatform modules apply the plugin. The Android app imports the generated JVM extension through its dependency on the networking module. Set `ANDROID_HOME` to your SDK for the standalone build.

```sh
./gradlew -Pversion=0.0.10-local publish
./gradlew -p tests/consumer -PcontinuumVersion=0.0.10-local \
  :network:run :app:testDebugUnitTest :app:assembleDebug \
  :shared:jvmTest :shared:compileCommonMainKotlinMetadata :shared:assembleAndroidMain \
  :shared:compileKotlinIosArm64 :shared:compileKotlinIosSimulatorArm64
```

The local version keeps unreleased code separate from published artifacts. To test a hosted version, use the consumer from its matching tag and pass `-PcontinuumRepo=<url>` and `-PcontinuumVersion=<version>` to the second command. Use `./gradlew publishToMavenLocal` to install the modules for projects using `mavenLocal()`.

## Diagnostics

All builds report failed confirmation and rollback writes to standard output, even with debugging off. These reports include the write kind and exception type. They omit the bucket name and error message.

The default artifact compiles out optional diagnostics. The Android KMP library has a single variant, so enable diagnostic code explicitly for a development build with `-PcontinuumDiagnostics=true`. Leave this property unset for distribution.

In a development build, `Continuum.debug` defaults to `Off`. Select `Continuum.DebugLogLevel.Normal` for requests, shared work, freshness, results and failures. Select `Trace` for setup, skipped edits, acknowledgments, confirmations, write kinds and individual relationship attempts.

Follow the operation ID from a composition load through the buckets and lookups it starts. Each lookup attempt gets a separate ID, with `retry=true` on a retry. Changes observed independently of a load may have no matching caller. Use static bucket and mutation names without private data. Values, keys, cursors and error messages stay out of the log.

## License

[MIT](LICENSE)
