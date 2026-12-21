package com.mtzaquia.continuum

import kotlinx.atomicfu.atomic
import kotlinx.coroutines.*
import kotlinx.coroutines.flow.*
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import kotlin.time.TimeSource

class InitialPageNotLoaded(name: String) : IllegalStateException("Initial page missing for $name")
class InconsistentStoredAvailability(name: String) : IllegalStateException("Unexpected stored availability for $name")

/** One shared snapshot. R determines load policies and paging. */
abstract class Bucket<T, R : LoadingKind> internal constructor(
    name: String,
    local: LocalSource<T>,
    remote: RemoteSource<out T, *>?,
) : Source<T>, Resetting, AutoCloseable {
    // A companion invoke is considered after the top-level factories. That lets the
    // IdentifiedList factory preserve ID lookups when pages are supplied inline.
    companion object {
        operator fun <E, M> invoke(
            remote: RemoteSource<List<E>, LoadingKind.RemotePaginated>,
            name: String = "Bucket",
            mutations: RemoteMutationScope<List<E>>.() -> M,
        ) = MutableRemotePaginatedBucket(name, PaginatedLocalSource.list(), remote, mutations)
    }

    private val state = BucketState(name, local, remote)
    private val loads = Loading(state)
    private val edits = Mutations(state, loads)

    override val snapshots = state.publication.snapshots
    override val updates = state.publication.updates
    override val loading = state.loading.asStateFlow()
    internal val pageState = state.pagination.asStateFlow()
    internal val signal = state.publication.signal
    internal fun <V> mapped(transform: (T) -> V) = state.publication.mapped(transform)
    internal suspend fun isCommitting() = state.gate.withLock { state.commit != null }
    internal var clock: TimeSource
        get() = state.clock
        set(value) { state.clock = value }

    init {
        Continuum.emit(trace = true) {
            "[lifecycle] configured ${state.identity} local=${if (state.store == null) "memory" else "custom"} remote=${remote != null} " +
                "paginated=${state.localPages || remote?.kind == LoadingKind.RemotePaginated} invalidation=${local.invalidations != null} " +
                "stale-after=${remote?.staleAfter.secondsText()}"
        }
        local.invalidations?.let { events ->
            state.scope.launch(start = CoroutineStart.UNDISPATCHED) {
                events.catch { state.failure("invalidation stream", it) }.collect {
                    try {
                        operation {
                            state.log("invalidation") { "received" }
                            reset()
                        }
                    } catch (_: Exception) {
                        ensureActive()
                    }
                }
            }
        }
    }

    /** Wait for the shared snapshot load. Read [value] and [error] for the outcome. */
    override suspend fun load() = request(LoadPolicy.Automatic)

    internal suspend fun request(policy: LoadPolicy) {
        try {
            state.perform("load") { loads.load(policy) }
        } catch (_: CancellationException) {
            // A cancelled waiter or superseded snapshot load has no result of its own.
        }
    }

    internal fun requestValidation() = state.markStale()
    internal suspend fun requestPage() = state.perform("next-page") { loads.next() }
    internal suspend fun <O> submit(name: String, action: suspend MutationExecution<T>.() -> O) =
        state.perform(name) { edits.run(name, action) }

    override suspend fun reset() = state.perform("reset") { edits.reset() }

    internal suspend fun loadForComposition(policy: CompositionLoadPolicy) = request(when (policy) {
        CompositionLoadPolicy.Automatic -> LoadPolicy.Automatic
        CompositionLoadPolicy.Local -> LoadPolicy.Local
        CompositionLoadPolicy.RemoteWhenAvailable ->
            if (state.remote == null) LoadPolicy.Local else LoadPolicy.Remote
    })

    override fun close() = state.scope.cancel()
}

/** The factory selects a concrete loading capability from the configured sources. */
open class LocalBucket<T> internal constructor(
    name: String,
    local: LocalSource<T>,
) : Bucket<T, LoadingKind.Local>(name, local, null), LocalLoading {
    override suspend fun load(policy: LoadPolicy.LocalOnly) = request(policy)
}

open class RemoteBucket<T> internal constructor(
    name: String,
    local: LocalSource<T>,
    remote: RemoteSource<T, LoadingKind.Remote>,
) : Bucket<T, LoadingKind.Remote>(name, local, remote), RemoteLoading {
    override suspend fun load(policy: LoadPolicy) = request(policy)
    override fun markStale() = requestValidation()
}

abstract class PaginatedBucket<T, R : LoadingKind.Paginated> internal constructor(
    name: String,
    local: LocalSource<T>,
    remote: RemoteSource<out T, *>?,
) : Bucket<T, R>(name, local, remote), PaginatedSource<T> {
    override val paginationStates get() = pageState
    override suspend fun loadNext() = requestPage()
}

open class LocalPaginatedBucket<T> internal constructor(
    name: String,
    local: LocalPageSource<T>,
) : PaginatedBucket<T, LoadingKind.LocalPaginated>(name, local.local, null), LocalLoading {
    override suspend fun load(policy: LoadPolicy.LocalOnly) = request(policy)
}

open class RemotePaginatedBucket<T> internal constructor(
    name: String,
    local: PaginatedLocalSource<T>,
    remote: RemoteSource<out T, LoadingKind.RemotePaginated>,
) : PaginatedBucket<T, LoadingKind.RemotePaginated>(name, local.local, remote), RemoteLoading {
    override suspend fun load(policy: LoadPolicy) = request(policy)
    override fun markStale() = requestValidation()
}

class MutableLocalBucket<T, M> internal constructor(
    name: String, local: LocalSource<T>, build: MutationScope<T>.() -> M,
) : LocalBucket<T>(name, local), Mutating<M> {
    private val operations = MutationScope(this).build()
    override fun <I, O> mutation(select: (M) -> Mutation<I, O>) = select(operations)
}

class MutableRemoteBucket<T, M> internal constructor(
    name: String, local: LocalSource<T>, remote: RemoteSource<T, LoadingKind.Remote>,
    build: RemoteMutationScope<T>.() -> M,
) : RemoteBucket<T>(name, local, remote), Mutating<M> {
    private val operations = RemoteMutationScope(this).build()
    override fun <I, O> mutation(select: (M) -> Mutation<I, O>) = select(operations)
}

class MutableLocalPaginatedBucket<T, M> internal constructor(
    name: String, local: LocalPageSource<T>, build: MutationScope<T>.() -> M,
) : LocalPaginatedBucket<T>(name, local), Mutating<M> {
    private val operations = MutationScope(this).build()
    override fun <I, O> mutation(select: (M) -> Mutation<I, O>) = select(operations)
}

class MutableRemotePaginatedBucket<T, M> internal constructor(
    name: String, local: PaginatedLocalSource<T>, remote: RemoteSource<out T, LoadingKind.RemotePaginated>,
    build: RemoteMutationScope<T>.() -> M,
) : RemotePaginatedBucket<T>(name, local, remote), Mutating<M> {
    private val operations = RemoteMutationScope(this).build()
    override fun <I, O> mutation(select: (M) -> Mutation<I, O>) = select(operations)
}

internal data class Published<T>(
    val update: Update<T>,
    val localError: Boolean = false,
    val checkpoint: Checkpoint<T>? = null,
    val unsaved: Boolean = false,
)

internal data class Rollback<T>(val published: Published<T>, val stored: Availability<T>? = null)

internal class Lane<T>(var rollback: Rollback<T>? = null) {
    var tail: CompletableDeferred<Unit>? = null
    var reset: Job? = null
}

// A dispatcher switch can discard a successful result if the caller cancels on the
// way back. The owner still needs it to confirm an endpoint or undo a completed write.
internal suspend fun <V> commitCallback(callback: suspend () -> V): V {
    var result: Result<V>? = null
    try {
        withContext(Dispatchers.Default) { result = runCatching { callback() } }
    } catch (cancelled: CancellationException) {
        if (result?.isSuccess != true || currentCoroutineContext().isActive) throw cancelled
    }
    return checkNotNull(result).getOrThrow()
}

internal class StaleMark

/** The gate protects decisions and publication. Only the I/O mutex spans calls to storage. */
internal class BucketState<T>(
    val name: String,
    local: LocalSource<T>,
    val remote: RemoteSource<out T, *>?,
) {
    val scope = CoroutineScope(SupervisorJob() + Dispatchers.Default)
    val gate = Mutex()

    // markStale is synchronous and may race a commit. Clear only the mark that work started with.
    private val mark = atomic<StaleMark?>(null)
    val staleMark get() = mark.value
    fun markStale() {
        mark.value = StaleMark()
        Continuum.emit(false) { "[load] marked stale $identity" }
    }
    fun clearMark(startedWith: StaleMark?) {
        if (startedWith != null) mark.compareAndSet(startedWith, null)
    }

    // Keep storage behavior, not the configuration that owns the original seed.
    val store = local.store
    val append = local.append
    val fetch = remote?.fetch ?: local.query
    val localPages = local.query != null
    var published = Published(Update(local.initial))
        private set
    val publication = Publication(published.update)
    val loading = MutableStateFlow(false)
    val pagination = MutableStateFlow(PaginationState())
    var clock: TimeSource = TimeSource.Monotonic
    var lane = Lane<T>()
    var commit: CompletableDeferred<Unit>? = null
        private set
    private val io = Mutex()
    private val instance = if (DIAGNOSTICS) Continuum.newId() else ""
    val identity = if (DIAGNOSTICS) "bucket=\"${name.escapedName()}\" instance=$instance" else ""

    // These writes can leave storage out of sync. Never include the configured name or error message.
    suspend fun persistenceFailure(action: String, error: Throwable) {
        val operation = if (DIAGNOSTICS) currentCoroutineContext()[OperationId]?.id else null
        val prefix = if (operation == null) "" else "[op:$operation]"
        val context = if (DIAGNOSTICS) " instance=$instance" else ""
        Continuum.sink.value("[persistence]$prefix $action failed$context error=${error::class.simpleName}")
    }

    suspend inline fun log(category: String, trace: Boolean = false, event: () -> String) {
        if (DIAGNOSTICS) diagnostic(category, currentCoroutineContext()[OperationId], trace) { "${event()} $identity" }
    }

    suspend fun failure(action: String, error: Throwable) = log("operation") {
        if (error is CancellationException) "$action cancelled" else "$action failed error=${error::class.simpleName}"
    }

    suspend inline fun <V> perform(action: String, crossinline block: suspend () -> V) = operation {
        try {
            block()
        } catch (error: Throwable) {
            if (DIAGNOSTICS) {
                val label = when {
                    error is InitialPageNotLoaded -> "next-page before initial load"
                    error is CancellationException && (action == "load" || action == "next-page") -> "$action wait"
                    else -> action
                }
                failure(label, error)
            }
            throw error
        }
    }

    fun publish(next: Published<T>, reset: Boolean = false, refresh: Boolean = false, keepValue: Boolean = false) {
        published = next
        pagination.value = pagination.value.copy(hasNextPage = next.checkpoint?.next != null)
        publication.publish(next.update, reset, refresh, keepValue = keepValue)
    }

    fun adoptStored(value: Availability<T>) {
        published = published.copy(update = published.update.copy(value = value), unsaved = false)
        publication.adoptStored(published.update)
    }

    fun clear() = publish(Published(Update(), unsaved = published.unsaved), reset = true)

    fun beginCommit() {
        check(commit == null)
        commit = CompletableDeferred()
    }

    fun finishCommit() {
        val waiting = commit
        commit = null
        waiting?.complete(Unit)
    }

    suspend inline fun <V> afterCommit(verify: () -> Unit = {}, block: () -> V): V {
        while (true) {
            currentCoroutineContext().ensureActive()
            gate.withLock {
                verify()
                val barrier = commit ?: return block()
                barrier
            }.await()
        }
    }

    // A revoked operation must never wait for a write in a newer reset lane.
    suspend inline fun <V> ifOwnedAfterCommit(owner: Lane<T>, block: () -> V): V? =
        afterCommit(verify = { if (lane !== owner) return null }, block = block)

    suspend fun read(): Availability<T> = io.withLock {
        log("load", trace = true) { "local read started" }
        withContext(Dispatchers.Default) { runCatching { checkNotNull(store).read() } }.getOrThrow().also {
            log("load", trace = !it.isAvailable) { if (it.isAvailable) "local hit count=${it.countForLog()}" else "local miss" }
        }
    }

    suspend fun write(change: PaginatedLocalWrite<T>, rollback: Boolean = false): Availability<T> = io.withLock {
        val kind = if (DIAGNOSTICS) when (change) {
            is PaginatedLocalWrite.InitialPage -> "initial-page"
            is PaginatedLocalWrite.NextPage -> "next-page"
            is PaginatedLocalWrite.Replace -> if (rollback) "rollback" else "replace"
            PaginatedLocalWrite.Reset -> "reset"
        } else ""
        log("persistence", trace = true) { "write started kind=$kind" }
        val result = commitCallback { checkNotNull(store).write(change) }
        if (result.isAvailable != change.payload.isAvailable) throw InconsistentStoredAvailability(name)
        log("persistence", trace = true) { "write completed kind=$kind" }
        result
    }
}
