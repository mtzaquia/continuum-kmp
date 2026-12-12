package com.mtzaquia.continuum

import kotlinx.coroutines.*
import kotlinx.coroutines.flow.*
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import kotlin.time.TimeSource

class InitialPageNotLoaded(name: String) : IllegalStateException("Initial remote page missing for $name")
class InconsistentStoredAvailability(name: String) : IllegalStateException("Unexpected stored availability for $name")

/** One shared snapshot. Op is Nothing for read-only buckets. R enables remote and page operations. */
class Bucket<T, Op, R : RemoteKind> internal constructor(
    name: String,
    local: LocalSource<T>,
    remote: RemoteSource<T, *>?,
    private val plan: (Op) -> MutationPlan<T>,
) : UpdateSource<T>, AutoCloseable {
    private val state = BucketState(name, local, remote)
    private val loads = Loading(state)
    private val edits = Mutations(state, loads)

    override val snapshots = state.publication.snapshots
    val updates = state.publication.updates
    val loading = state.loading.asStateFlow()
    val isLoading get() = loading.value
    internal val pageState = state.pagination.asStateFlow()
    internal val signal = state.publication.signal
    internal var clock: TimeSource
        get() = state.clock
        set(value) { state.clock = value }

    init {
        state.log("configured", trace = true)
        local.invalidations?.let { events ->
            state.scope.launch(start = CoroutineStart.UNDISPATCHED) {
                events.catch { state.log("invalidation stream failed") }.collect {
                    try {
                        reset()
                    } catch (_: Exception) {
                        ensureActive()
                        state.log("invalidation failed")
                    }
                }
            }
        }
    }

    suspend fun load() = request(LoadPolicy.Automatic)
    internal suspend fun request(policy: LoadPolicy) = loads.load(policy)
    internal suspend fun requestPage() = loads.next()
    suspend fun mutate(operation: Op): MutationResult = edits.run { plan(operation) }
    suspend fun reset() = edits.reset()

    override suspend fun loadForComposition(policy: CompositionLoadPolicy) {
        try {
            request(when (policy) {
                CompositionLoadPolicy.Automatic -> LoadPolicy.Automatic
                CompositionLoadPolicy.Local -> LoadPolicy.Local
                CompositionLoadPolicy.RemoteWhenAvailable ->
                    if (state.remote == null) LoadPolicy.Local else LoadPolicy.Remote
            })
        } catch (_: Exception) {
            currentCoroutineContext().ensureActive() // Source failures are part of the update.
        }
    }

    override fun close() = state.scope.cancel()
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
    val local: LocalSource<T>,
    val remote: RemoteSource<T, *>?,
) {
    val scope = CoroutineScope(SupervisorJob() + Dispatchers.Default)
    val gate = Mutex()
    val publication = Publication(Update(local.initial))
    val loading = MutableStateFlow(false)
    val pagination = MutableStateFlow(PaginationState())
    var published = Published(Update(local.initial))
        private set
    var clock: TimeSource = TimeSource.Monotonic
    var lane = Lane<T>()
    var commit: CompletableDeferred<Unit>? = null
        private set
    private val io = Mutex()
    private val instance = Continuum.newId()

    fun log(event: String, trace: Boolean = false) = Continuum.log(name, instance, event, trace)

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
        log("storage read", trace = true)
        coroutineScope { runCatching { checkNotNull(local.store).read() } }.getOrThrow()
    }

    suspend fun write(change: LocalWrite<T>): Availability<T> = io.withLock {
        log("storage write", trace = true)
        // Isolate store cancellation, but remember a successful, non-cancellable commit
        // before the scope checks caller cancellation. Rollback must undo that write.
        var committed: Availability<T>? = null
        try {
            coroutineScope { committed = checkNotNull(local.store).write(change) }
        } catch (cancelled: CancellationException) {
            if (committed == null || currentCoroutineContext().isActive) throw cancelled
        }
        val result = checkNotNull(committed)
        if (result.isAvailable != change.payload.isAvailable) throw InconsistentStoredAvailability(name)
        result
    }
}
