package com.mtzaquia.continuum

import kotlinx.coroutines.*
import kotlinx.coroutines.flow.*
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import kotlin.time.TimeSource

class InitialPageNotLoaded(name: String) : IllegalStateException("Initial page missing for $name")
class InconsistentStoredAvailability(name: String) : IllegalStateException("Unexpected stored availability for $name")

/** One shared snapshot. Op is Nothing for read-only buckets. R determines load policies and paging. */
abstract class Bucket<T, Op, R : LoadingKind> internal constructor(
    name: String,
    local: LocalSource<T>,
    remote: RemoteSource<out T, *>?,
    private val plan: (Op) -> MutationPlan<T>,
) : Source<T>, Mutating<Op>, Resetting, AutoCloseable {
    private val state = BucketState(name, local, remote)
    private val loads = Loading(state)
    private val edits = Mutations(state, loads)

    override val snapshots = state.publication.snapshots
    override val updates = state.publication.updates
    override val loading = state.loading.asStateFlow()
    internal val pageState = state.pagination.asStateFlow()
    internal val signal = state.publication.signal
    internal suspend fun isCommitting() = state.gate.withLock { state.commit != null }
    internal var clock: TimeSource
        get() = state.clock
        set(value) { state.clock = value }

    init {
        Continuum.emit(trace = true) {
            "[lifecycle] configured ${state.identity} local=1 writable=1 remote=${remote != null} " +
                "paginated=${state.localPages || remote?.kind == LoadingKind.RemotePaginated} invalidations=${if (local.invalidations == null) 0 else 1} " +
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

    internal suspend fun requestPage() = state.perform("next-page") { loads.next() }
    override suspend fun mutate(operation: Op): MutationResult = state.perform("mutate") { edits.run { plan(operation) } }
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
class LocalBucket<T, Op> internal constructor(
    name: String,
    local: LocalSource<T>,
    plan: (Op) -> MutationPlan<T>,
) : Bucket<T, Op, LoadingKind.Local>(name, local, null, plan), LocalLoading {
    override suspend fun load(policy: LoadPolicy.LocalOnly) = request(policy)
}

class RemoteBucket<T, Op> internal constructor(
    name: String,
    local: LocalSource<T>,
    remote: RemoteSource<T, LoadingKind.Remote>,
    plan: (Op) -> MutationPlan<T>,
) : Bucket<T, Op, LoadingKind.Remote>(name, local, remote, plan), RemoteLoading {
    override suspend fun load(policy: LoadPolicy) = request(policy)
}

abstract class PaginatedBucket<T, Op, R : LoadingKind.Paginated> internal constructor(
    name: String,
    local: LocalSource<T>,
    remote: RemoteSource<out T, *>?,
    plan: (Op) -> MutationPlan<T>,
) : Bucket<T, Op, R>(name, local, remote, plan), PaginatedSource<T> {
    override val paginationStates get() = pageState
    override suspend fun loadNext() = requestPage()
}

class LocalPaginatedBucket<T, Op> internal constructor(
    name: String,
    local: LocalPageSource<T>,
    plan: (Op) -> MutationPlan<T>,
) : PaginatedBucket<T, Op, LoadingKind.LocalPaginated>(name, local.local, null, plan), LocalLoading {
    override suspend fun load(policy: LoadPolicy.LocalOnly) = request(policy)
}

class RemotePaginatedBucket<T, Op> internal constructor(
    name: String,
    local: PaginatedLocalSource<T>,
    remote: RemoteSource<out T, LoadingKind.RemotePaginated>,
    plan: (Op) -> MutationPlan<T>,
) : PaginatedBucket<T, Op, LoadingKind.RemotePaginated>(name, local.local, remote, plan), RemoteLoading {
    override suspend fun load(policy: LoadPolicy) = request(policy)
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

/** The gate protects decisions and publication. Only the I/O mutex spans calls to storage. */
internal class BucketState<T>(
    val name: String,
    local: LocalSource<T>,
    val remote: RemoteSource<out T, *>?,
) {
    val scope = CoroutineScope(SupervisorJob() + Dispatchers.Default)
    val gate = Mutex()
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
    val identity = if (DIAGNOSTICS) "bucket=\"${name.escapedName()}\" instance=${Continuum.newId()}" else ""

    suspend inline fun log(category: String, trace: Boolean = false, event: () -> String) {
        Continuum.emit(trace) {
            val id = currentCoroutineContext()[OperationId]?.id
            "[$category]" + (if (id == null) "" else "[op:$id]") + " ${event()} $identity"
        }
    }

    suspend fun failure(action: String, error: Throwable) = log("operation") {
        if (error is CancellationException) "$action cancelled" else "$action failed error=${error::class.simpleName}"
    }

    suspend inline fun <V> perform(action: String, crossinline block: suspend () -> V) = operation {
        try {
            block()
        } catch (error: Throwable) {
            if (DIAGNOSTICS) failure(action, error)
            throw error
        }
    }

    fun publish(next: Published<T>, reset: Boolean = false, refresh: Boolean = false) {
        published = next
        pagination.value = pagination.value.copy(hasNextPage = next.checkpoint?.next != null)
        publication.publish(next.update, reset, refresh)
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

    suspend inline fun <V> afterCommit(block: () -> V): V {
        while (true) {
            currentCoroutineContext().ensureActive()
            gate.withLock {
                val barrier = commit ?: return block()
                barrier
            }.await()
        }
    }

    suspend fun read(): Availability<T> = io.withLock {
        log("load", trace = true) { "local read started" }
        coroutineScope { runCatching { checkNotNull(store).read() } }.getOrThrow().also {
            log("load", trace = true) { if (it.isAvailable) "local hit" else "local miss" }
        }
    }

    suspend fun write(change: PaginatedLocalWrite<T>): Availability<T> = io.withLock {
        log("persistence", trace = true) { "write started" }
        // Isolate store cancellation, but remember a successful, non-cancellable commit
        // before the scope checks caller cancellation. Rollback must undo that write.
        var committed: Availability<T>? = null
        try {
            coroutineScope { committed = checkNotNull(store).write(change) }
        } catch (cancelled: CancellationException) {
            if (committed == null || currentCoroutineContext().isActive) throw cancelled
        }
        val result = checkNotNull(committed)
        if (result.isAvailable != change.payload.isAvailable) throw InconsistentStoredAvailability(name)
        log("persistence", trace = true) { "write completed" }
        result
    }
}
