package com.mtzaquia.continuum

import kotlinx.coroutines.flow.*

sealed class Availability<out T> {
    data object Unavailable : Availability<Nothing>()
    data class Available<out T>(val value: T) : Availability<T>()

    val isAvailable get() = this is Available

    /** Returns null for both an unavailable snapshot and an available null. */
    fun getOrNull(): T? = getOrElse { null }

    fun get(): T = getOrElse { throw UnavailableException() }

    inline fun <R> map(transform: (T) -> R): Availability<R> = when (this) {
        Unavailable -> Unavailable
        is Available -> Available(transform(value))
    }
}

/** Evaluate [defaultValue] only when unavailable. An available null passes through. */
inline fun <T> Availability<T>.getOrElse(defaultValue: () -> T): T = when (this) {
    Availability.Unavailable -> defaultValue()
    is Availability.Available -> value
}

class UnavailableException : NoSuchElementException("Snapshot unavailable")

data class Update<out T>(
    val value: Availability<T> = Availability.Unavailable,
    val error: Throwable? = null,
) {
    internal val idle get() = !value.isAvailable && error == null
}

/** When an input requests a load. All three options keep observing values and errors. */
enum class LoadForwarding {
    /** Forward every request. An automatic load may still reuse a fresh snapshot. */
    Always,

    /** Forward only while the source has no snapshot, even for a forced refresh. */
    IfUnavailable,

    /** Observe the source without requesting a load through this input. */
    Skip,
}

/** How a composition loads the inputs that participate in this request. */
enum class CompositionLoadPolicy { Automatic, Local, RemoteWhenAvailable }

/** Read and load a bucket or composition without exposing mutation or reset. */
interface Source<out T> : CompositionInput<T> {
    val snapshots: StateFlow<Update<T>>
    val value get() = snapshots.value.value
    val error get() = snapshots.value.error
    val isLoaded get() = value.isAvailable
    val updates: Flow<Update<T>>
    val loading: StateFlow<Boolean>
    val isLoading get() = loading.value
    suspend fun load()
}

/** Request either automatic loading or an explicit local read on a local-only bucket. */
interface LocalLoading {
    suspend fun load(policy: LoadPolicy.LocalOnly)
}

/** Remote-backed buckets accept all three policies, including local reads. */
interface RemoteLoading {
    suspend fun load(policy: LoadPolicy)

    /** Request validation on the next automatic load without starting work or emitting an update. */
    fun markStale()
}

/** Advance a local or remote feed without depending on its snapshot type. */
interface Paginating {
    val paginationStates: StateFlow<PaginationState>
    val pagination get() = paginationStates.value
    /** Throws page failures directly. A failed page keeps its cursor for retry. */
    suspend fun loadNext()
}

/** Select a bound operation from the mutation set built for this bucket. */
interface Mutating<out M> {
    /** Select a bound call synchronously. Only invocation submits work to the current queue. */
    fun <I, O> mutation(select: (M) -> Mutation<I, O>): Mutation<I, O>
}

/** A builder returning a single operation needs no named set. */
val <I, O> Mutating<Mutation<I, O>>.mutate: Mutation<I, O> get() = mutation { it }

/** Clear published state and pagination while keeping subscribers connected. */
interface Resetting {
    /**
     * Clear memory immediately, then finish reserved writes and reset storage.
     * Failure or cancellation after clearing propagates without restoring the snapshot.
     * New loads wait for cleanup and can read any data retained by the store.
     */
    suspend fun reset()
}

/** A named combination for properties that need both observation and paging. */
interface PaginatedSource<out T> : Source<T>, Paginating

// A refresh can invalidate a relationship even when the new snapshot compares equal.
internal data class Revision(val reset: Long = 0, val refresh: Long = 0)

internal data class Signal<out T>(
    val update: Update<T>,
    val revision: Revision = Revision(),
    val errors: List<Throwable> = listOfNotNull(update.error),
    val idleInputs: List<Boolean> = listOf(!update.value.isAvailable && errors.isEmpty()),
)

// StateFlow normally discards an equal replacement entirely. Keep the committed
// instance for reads and new collectors, and conflate only at the observer boundary.
private class Frame<T>(
    val signal: Signal<T>,
    val sequence: Long = 0,
    val cache: ValueCache = ValueCache(),
    val checkpoint: Long = 0,
)

// An edit and its stored result share a sequence. Compare the original values
// before conversion, since a mapper can create objects with reference equality.
private fun <T> Flow<Frame<T>>.notifications() =
    distinctUntilChangedBy { it.sequence to it.signal.update.value }

internal class SnapshotView<T>(
    val snapshots: StateFlow<Update<T>>,
    val signal: StateFlow<Signal<T>>,
    val updates: Flow<Update<T>>,
)

/** Select a stable key without waiting for a collector to copy the new state. */
fun <T, K> StateFlow<T>.invalidationKey(select: (T) -> K): StateFlow<K> =
    StateView(this, { select(value) })

@OptIn(kotlinx.coroutines.ExperimentalForInheritanceCoroutinesApi::class)
internal class StateView<V>(
    private val changes: Flow<*>,
    private val current: () -> V,
) : StateFlow<V> {
    override val value get() = current()
    override val replayCache get() = listOf(value)
    override suspend fun collect(collector: FlowCollector<V>): Nothing {
        changes.map { value }.distinctUntilChanged().collect(collector)
        error("StateFlow completed")
    }
}

internal class Publication<T>(initial: Update<T>, private val validate: () -> Unit = {}) {
    private val frames = MutableStateFlow(Frame(Signal(initial)))
    // Retain a backlog only while a subscriber is behind. Late collectors see one current outcome.
    private val events = MutableSharedFlow<Frame<T>>(replay = 1, extraBufferCapacity = Int.MAX_VALUE)
        .apply { tryEmit(frames.value) }
    private val direct = view { it.signal }
    val current get() = frames.value.signal.update
    val sequence get() = frames.value.sequence
    val checkpoint get() = frames.value.checkpoint
    val snapshots = direct.snapshots
    val signal = direct.signal
    val updates = direct.updates

    fun publish(update: Update<T>, reset: Boolean = false, refresh: Boolean = false,
                errors: List<Throwable> = listOfNotNull(update.error), keepValue: Boolean = false, checkpoint: Long = 0) {
        val old = frames.value
        val prior = old.signal.revision
        val revision = Revision(if (reset) prior.reset + 1 else prior.reset, if (refresh) prior.refresh + 1 else prior.refresh)
        commit(Frame(Signal(update, revision, errors), old.sequence + 1, if (keepValue) old.cache else ValueCache(), checkpoint))
    }

    fun adoptStored(update: Update<T>) {
        val old = frames.value
        if (old.signal.update.value === update.value) return
        commit(Frame(old.signal.copy(update = update), old.sequence))
    }

    private fun commit(frame: Frame<T>) {
        val old = frames.value
        if (frame.cache !== old.cache) old.cache.retire()
        frames.value = frame
        // An unconfined observer can synchronously invalidate this very frame.
        if (frames.value === frame) check(events.tryEmit(frame))
    }

    fun <V> mapped(transform: (T) -> V): SnapshotView<V> {
        val slot = Slot<V>()
        return view { frame ->
            val source = frame.signal
            val value = frame.cache.map(slot, source.update.value, transform)
            Signal(Update(value, source.update.error), source.revision, source.errors, source.idleInputs)
        }
    }

    private fun <V> view(select: (Frame<T>) -> Signal<V>) = SnapshotView(
        snapshots = StateView(frames.notifications()) { validate(); select(frames.value).update },
        signal = StateView(frames.notifications()) { validate(); select(frames.value) },
        updates = flow {
            validate()
            var previous: Signal<V>? = null
            events.notifications().collect { frame ->
                val next = select(frame)
                val prior = previous
                val cleared = prior != null && !prior.update.idle &&
                    (next.update.idle || prior.revision.reset != next.revision.reset)
                if (cleared) emit(Update())
                if (!next.update.idle && (cleared || prior?.update != next.update)) emit(next.update)
                previous = next
            }
        },
    )
}
