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

/** Shorthand for [Input.optional] with the default load forwarding rule. */
fun <T> Source<T>.optional(ignoringErrors: Boolean = false): Input<T?> =
    Input(this).optional(ignoringErrors)

/** Pair the latest available values. A change to either side can update the pair. */
fun <T, U> CompositionInput<T>.combine(other: CompositionInput<U>): Input<Pair<T, U>> =
    asInput().pairWith(other.asInput())

class Input<out T> internal constructor(
    internal val invalidation: (() -> Long)?,
    internal val read: () -> Signal<T>,
    internal val changes: Flow<*>,
    internal val load: suspend (LoadSession) -> Unit,
) : CompositionInput<T> {
    internal constructor(read: () -> Signal<T>, changes: Flow<*>, load: suspend (LoadSession) -> Unit) :
        this(null, read, changes, load)

    constructor(state: StateFlow<T>) : this({ Signal(Update(Availability.Available(state.value))) }, state, {})

    /**
     * Supply the current value or null when unavailable. Errors are forwarded by default.
     * Set [ignoringErrors] to omit this input's errors, including nested and relationship
     * failures, before aggregation. Observation, loading and the source itself are unchanged.
     */
    fun optional(ignoringErrors: Boolean = false): Input<T?> = Input(invalidation, {
        val state = read()
        val value = Availability.Available(state.update.value.getOrNull())
        if (ignoringErrors) Signal(Update(value))
        else Signal(Update(value, state.update.error), errors = state.errors)
    }, changes, load)

    private fun combinedInvalidation(other: Input<*>): (() -> Long)? {
        val left = invalidation ?: return other.invalidation
        val right = other.invalidation ?: return left
        return { left() + right() }
    }

    internal fun <U> pairWith(other: Input<U>): Input<Pair<T, U>> = Input(combinedInvalidation(other), {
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
 * Observe [source] and decide on each load whether to forward the request.
 * [LoadForwarding.IfUnavailable] checks the source before [Input.optional] supplies a fallback.
 * Participating built-in sources share the load session and policy. A custom [Source]
 * receives [Source.load] for every policy. Use the update and load overload to forward a policy.
 */
fun <T> Input(source: Source<T>, loadForwarding: LoadForwarding = LoadForwarding.Always): Input<T> {
    val signal = when (source) {
        is Bucket<T, *> -> source.signal
        is MappedBucket<T, *> -> source.signal
        is Composition<T> -> source.signal
        else -> null
    }
    val owner = (source as? MappedBucket<*, *>)?.original ?: source
    val invalidation = when (owner) {
        is Bucket<*, *> -> owner.invalidation
        is Composition<*> -> owner.invalidation
        else -> null
    }
    return Input(invalidation, { signal?.value ?: Signal(source.snapshots.value) }, signal ?: source.snapshots) { session ->
        // A skipped path must leave this identity available to a sibling.
        val forward = when (loadForwarding) {
            LoadForwarding.Always -> true
            LoadForwarding.IfUnavailable -> !source.isLoaded
            LoadForwarding.Skip -> false
        }
        if (forward) session.visit(owner) {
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

// A synchronous key check may reset an input and call back into this graph.
// Sample before taking the composition lock. Only the transform runs inside it.
private typealias Evaluation<T> = (String, OperationId?) -> Signal<T>

private fun <A> Input<A>.sample(): Signal<A>? {
    val first = read()
    if (first.idleInputs.size <= 1) return first
    // A background publication can land between sibling reads.
    val second = read()
    return if (first == second || second == read()) second else null
}

/** Observes the declared inputs immediately. Close when the derived value is no longer needed. */
class Composition<T> private constructor(
    private val input: Input<*>,
    private val sample: () -> Evaluation<T>?,
) : Source<T>, AutoCloseable {
    private val scope = CoroutineScope(SupervisorJob() + Dispatchers.Default)
    private val lock = SynchronizedObject()
    private val instance = if (DIAGNOSTICS) Continuum.newId() else ""
    private val trace = if (DIAGNOSTICS) LoadTrace(lock) else null
    // Optional inputs may produce the same fallback in two sessions. Keep
    // invalidation separate from availability and visible through nested graphs.
    internal val invalidation = input.invalidation
    private fun validate() {
        val version = invalidation?.invoke() ?: return
        if (output.checkpoint != version && scope.isActive) recompute()
    }
    private val output = Publication<T>(Update(), ::validate)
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

    private fun recompute() {
        while (true) {
            val sequence = output.sequence
            val version = invalidation?.invoke() ?: 0L
            val evaluate = sample() ?: return
            if (invalidation != null && invalidation() != version) continue
            synchronized(lock) {
                // A concurrent evaluation won while we sampled. Recheck the
                // inputs rather than publishing an older combination over it.
                if (sequence == output.sequence) {
                    val next = evaluate(instance, trace?.current())
                    if (sequence != output.sequence) return
                    val reset = next.revision.reset != revision.reset || (!output.current.idle && next.update.idle) ||
                        previousIdle.indices.any { !previousIdle[it] && next.idleInputs[it] }
                    previousIdle = next.idleInputs
                    val refresh = next.revision.refresh != revision.refresh || version != output.checkpoint
                    revision = next.revision
                    output.publish(next.update, reset, refresh, next.errors, checkpoint = version)
                    return
                }
            }
        }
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
            return Composition(bound) {
                val state = bound.sample() ?: return@Composition null
                fun(instance: String, op: OperationId?): Signal<T> {
                    if (state == previous) return checkNotNull(cached)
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
                    return Signal(update, state.revision, errors, state.idleInputs).also {
                        previous = state
                        cached = it
                    }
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
