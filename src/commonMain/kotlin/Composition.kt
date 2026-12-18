package com.mtzaquia.continuum

import kotlinx.atomicfu.locks.SynchronizedObject
import kotlinx.atomicfu.locks.synchronized
import kotlinx.coroutines.*
import kotlinx.coroutines.flow.*
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock

class CompositionError(errors: List<Throwable>) : Exception(errors.firstOrNull()?.message, errors.firstOrNull()) {
    val errors: List<Throwable> = errors.flatMap { if (it is CompositionError) it.errors else listOf(it) }
}

/** One load of the graph visits each identity once, including sources shared by nested branches. */
internal class LoadSession(val policy: CompositionLoadPolicy) {
    private val gate = Mutex()
    private val visits = mutableListOf<Pair<Any, CompletableDeferred<Unit>>>()

    suspend fun visit(source: Any, operation: suspend () -> Unit) {
        val done = CompletableDeferred<Unit>()
        val pending = gate.withLock {
            currentCoroutineContext().ensureActive()
            visits.firstOrNull { it.first === source }?.second.also {
                if (it == null) visits += source to done
            }
        }
        if (pending != null) return pending.await()
        try {
            operation()
        } finally {
            done.complete(Unit)
        }
    }
}

/** A source or an explicit adapter that a [Composition] can observe and load. */
sealed interface CompositionInput<out T>

internal fun <T> CompositionInput<T>.asInput(): Input<T> = when (this) {
    is Input<T> -> this
    is Source<T> -> Input(this)
}

/** Supply null when the source is unavailable, while preserving any load error. */
fun <T> Source<T>.optional(): Input<T?> = Input(this).optional()

/** Pair the latest available values. A change to either side can update the pair. */
fun <T, U> CompositionInput<T>.combine(other: CompositionInput<U>): Input<Pair<T, U>> =
    asInput().pairWith(other.asInput())

class Input<out T> internal constructor(
    internal val read: () -> Signal<T>,
    internal val changes: Flow<*>,
    internal val load: suspend (LoadSession) -> Unit,
) : CompositionInput<T> {
    constructor(state: StateFlow<T>) : this({ Signal(Update(Availability.Available(state.value))) }, state, {})

    fun optional(): Input<T?> = Input({
        val state = read()
        val value = state.update.value.getOrNull()
        Signal(Update(Availability.Available(value), state.update.error), errors = state.errors)
    }, changes, load)

    internal fun <U> pairWith(other: Input<U>): Input<Pair<T, U>> = Input({
        val a = read()
        val b = other.read()
        val first = a.update.value
        val second = b.update.value
        val pair = if (first is Availability.Available && second is Availability.Available)
            Availability.Available(first.value to second.value) else Availability.Unavailable
        val revision = Revision(a.revision.reset + b.revision.reset, a.revision.refresh + b.revision.refresh)
        // A missing input can reset in the same pass that a sibling fails.
        // The aggregate value and errors alone cannot distinguish that from a failure.
        Signal(Update(pair), revision, a.errors + b.errors, a.idleInputs + b.idleInputs)
    }, merge(changes, other.changes)) { session ->
        coroutineScope {
            launch { load(session) }
            other.load(session)
        }
    }
}

/**
 * Built-in sources share the load session and policy. A custom [Source] receives
 * [Source.load] for every policy. Use the update and load overload to forward a policy.
 */
fun <T> Input(source: Source<T>, loads: Boolean = true): Input<T> {
    val signal = when (source) {
        is Bucket<T, *> -> source.signal
        is MappedBucket<T, *> -> source.signal
        is Composition<T> -> source.signal
        else -> null
    }
    val owner = (source as? MappedBucket<*, *>)?.original ?: source
    return Input({ signal?.value ?: Signal(source.snapshots.value) }, signal ?: source.snapshots) { session ->
        if (loads) session.visit(owner) {
            when (owner) {
                is Composition<*> -> owner.load(session)
                is Bucket<*, *> -> owner.loadForComposition(session.policy)
                else -> owner.load()
            }
        }
    }
}

/** Adapt external state. Share an identity to coalesce loads across a composition graph. */
fun <T> Input(
    id: Any = Any(),
    update: StateFlow<Update<T>>,
    load: (suspend (CompositionLoadPolicy) -> Unit)? = null,
): Input<T> = Input(read = { Signal(update.value) }, changes = update) { session ->
    if (load != null) session.visit(id) { load(session.policy) }
}

/** Observes the declared inputs immediately. Close when the derived value is no longer needed. */
class Composition<T> private constructor(
    private val input: Input<*>,
    private val evaluate: (String, OperationId?) -> Signal<T>,
) : Source<T>, AutoCloseable {
    private val scope = CoroutineScope(SupervisorJob() + Dispatchers.Default)
    private val lock = SynchronizedObject()
    private val instance = if (DIAGNOSTICS) Continuum.newId() else ""
    private val trace = if (DIAGNOSTICS) LoadTrace(lock) else null
    private val output = Publication<T>(Update())
    private var revision = Revision()
    private var previousIdle = emptyList<Boolean>()
    private var activeLoads = 0
    private val progress = MutableStateFlow(false)
    override val loading = progress.asStateFlow()
    override val snapshots = output.snapshots
    override val updates = output.updates
    internal val signal = output.signal

    init {
        recompute()
        scope.launch(start = CoroutineStart.UNDISPATCHED) {
            input.changes.collect { recompute() }
        }
    }

    private fun recompute() = synchronized(lock) {
        val op = trace?.current()
        val next = evaluate(instance, op)
        val reset = next.revision.reset != revision.reset || (!snapshots.value.idle && next.update.idle) ||
            previousIdle.indices.any { !previousIdle[it] && next.idleInputs[it] }
        previousIdle = next.idleInputs
        output.publish(next.update, reset, next.revision.refresh != revision.refresh, next.errors)
        revision = next.revision
    }

    override suspend fun load() = load(CompositionLoadPolicy.Automatic)
    suspend fun load(policy: CompositionLoadPolicy) = operation { load(LoadSession(policy)) }

    internal suspend fun load(session: LoadSession) {
        if (trace == null) return loadInputs(session)
        val op = currentCoroutineContext()[OperationId]
        diagnostic("composition", op) { "requested instance=$instance policy=${session.policy}" }
        try {
            trace.track { loadInputs(session) }
        } finally {
            diagnostic("composition", op) {
                val result = signal.value
                val status = if (currentCoroutineContext().isActive) "finished" else "cancelled"
                "$status load instance=$instance available=${result.update.value.isAvailable} errors=${result.errors.size}"
            }
        }
    }

    private suspend fun loadInputs(session: LoadSession) {
        currentCoroutineContext().ensureActive()
        synchronized(lock) { progress.value = ++activeLoads > 0 }
        try {
            input.load(session)
            recompute()
        } finally {
            synchronized(lock) { progress.value = --activeLoads > 0 }
        }
    }

    override fun close() = scope.cancel()

    companion object {
        operator fun <A, T> invoke(
            input: CompositionInput<A>,
            mapFailures: (List<Throwable>) -> Throwable = ::CompositionError,
            transform: (A) -> T,
        ): Composition<T> {
            val bound = input.asInput()
            var previous: Signal<A>? = null
            var cached: Signal<T>? = null
            return Composition(bound) { instance, op ->
                var state = bound.read()
                if (state == previous) return@Composition checkNotNull(cached)
                // A background publication can land between sibling reads. Confirm the
                // combined sample before invoking user code. Under continuous changes,
                // keep the last result and let the next invalidation drive evaluation.
                if (state.idleInputs.size > 1) {
                    val second = bound.read()
                    if (state != second) {
                        if (second != bound.read()) return@Composition cached ?: Signal(Update())
                        state = second
                        if (state == previous) return@Composition checkNotNull(cached)
                    }
                }
                val errors = state.errors.toMutableList()
                val value = try {
                    state.update.value.map(transform)
                } catch (error: Exception) {
                    diagnostic("composition", op) {
                        "transform ${error.status()} instance=$instance error=${error::class.simpleName}"
                    }
                    errors += error
                    Availability.Unavailable
                }
                diagnostic("composition", op, trace = true) {
                    "evaluated instance=$instance available=${value.isAvailable} errors=${errors.size}"
                }
                val update = Update(value, if (errors.isEmpty()) null else mapFailures(errors))
                Signal(update, state.revision, errors, state.idleInputs).also {
                    previous = state
                    cached = it
                }
            }
        }

        operator fun <A, B, T> invoke(
            a: CompositionInput<A>, b: CompositionInput<B>,
            mapFailures: (List<Throwable>) -> Throwable = ::CompositionError,
            transform: (A, B) -> T,
        ) = invoke(a.combine(b), mapFailures) { (x, y) -> transform(x, y) }

        operator fun <A, B, C, T> invoke(
            a: CompositionInput<A>, b: CompositionInput<B>, c: CompositionInput<C>,
            mapFailures: (List<Throwable>) -> Throwable = ::CompositionError,
            transform: (A, B, C) -> T,
        ) = invoke(a.combine(b), c, mapFailures) { (x, y), z -> transform(x, y, z) }
    }
}
