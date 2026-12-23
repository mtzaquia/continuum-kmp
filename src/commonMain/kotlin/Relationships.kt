package com.mtzaquia.continuum

import kotlinx.atomicfu.locks.SynchronizedObject
import kotlinx.atomicfu.locks.synchronized
import kotlinx.coroutines.*
import kotlinx.coroutines.flow.MutableStateFlow
import kotlin.coroutines.EmptyCoroutineContext

data class ResolvedSnapshot<out Root, ID, out Related>(val root: Root, val related: Map<ID, Related>)

/**
 * [scope] owns observation and lookups independently of any one load caller.
 * [LoadForwarding] controls only the root load. Observed IDs still resolve and
 * a later composition load can retry failed lookups even when the root is skipped.
 * [resolve] runs on [Dispatchers.Default] and may run concurrently for distinct IDs.
 * If several lookups fail, the first ID in root order determines the error.
 */
fun <Item, Root : Collection<Item>, ID, Related> CompositionInput<Root>.resolving(
    scope: CoroutineScope,
    id: (Item) -> ID,
    resolve: suspend (ID) -> Related,
): Input<ResolvedSnapshot<Root, ID, Related>> = Relationship(asInput(), scope, id, resolve).input()

private class Lookup<T> {
    lateinit var task: Job
    var result: Result<T>? = null
}

private class Relationship<Item, Root : Collection<Item>, ID, Related>(
    private val source: Input<Root>,
    private val scope: CoroutineScope,
    private val id: (Item) -> ID,
    private val resolve: suspend (ID) -> Related,
) {
    private val lock = SynchronizedObject()
    private val trace = if (DIAGNOSTICS) LoadTrace(lock) else null
    private val output = MutableStateFlow(Signal<ResolvedSnapshot<Root, ID, Related>>(Update()))
    private var root: Signal<Root>? = null
    private var checkpoint = -1L
    private var observation = 0L
    private var entries = mapOf<ID, Lookup<Related>>()
    private var remaining = 0
    private var pending: CompletableDeferred<Unit>? = null
    private var failure: Throwable? = null

    init {
        observe()
        scope.launch(start = CoroutineStart.UNDISPATCHED) {
            try {
                source.changes.collect { observe() }
            } finally {
                synchronized(lock) { pending?.cancel() }
            }
        }
    }

    private fun validate() {
        val version = source.invalidation?.invoke() ?: return
        if (synchronized(lock) { version != checkpoint } && scope.isActive) observe()
    }

    fun input() = Input(source.invalidation, { validate(); output.value }, output) { session ->
        session.visit(this) {
            if (trace == null) load(session) else trace.track { load(session) }
        }
    }

    private suspend fun load(session: LoadSession) {
        scope.ensureActive()
        // Only retry lookups whose failure was visible when this load started.
        val failed = synchronized(lock) {
            if (failure == null) emptyMap() else entries.filterValues { it.result?.isFailure == true }
        }
        source.load(session)
        currentCoroutineContext().ensureActive()
        scope.ensureActive()
        observe(failed)
        while (true) {
            scope.ensureActive()
            val wait = synchronized(lock) { pending } ?: break
            wait.await()
            observe()
        }
    }

    private fun observe(retry: Map<ID, Lookup<Related>> = emptyMap()) {
        // Reading a keyed root can synchronously clear a parent composition.
        // Never hold the relationship lock across that read.
        while (true) {
            val before = synchronized(lock) { observation }
            val version = source.invalidation?.invoke() ?: 0L
            val current = source.read()
            if (source.invalidation != null && source.invalidation() != version) continue
            val tasks = synchronized(lock) {
                if (before != observation) return@synchronized null
                reconcile(current, version, retry)
            } ?: continue
            tasks.forEach { it.start() }
            return
        }
    }

    private fun reconcile(
        current: Signal<Root>, version: Long, retry: Map<ID, Lookup<Related>>,
    ): List<Job> {
        val invalidated = version != checkpoint
        val old = root
        if (!invalidated && old == current && retry.isEmpty()) {
            if (remaining == 0 && pending != null) publish(current)
            return emptyList()
        }
        observation++
        checkpoint = version
        root = current
        val reset = invalidated || old?.revision?.reset != current.revision.reset || !current.update.value.isAvailable
        val keep = !reset && old.revision == current.revision
        val next = linkedMapOf<ID, Lookup<Related>>()
        val start = mutableListOf<Job>()
        val value = current.update.value
        if (value is Availability.Available) {
            for (element in value.value) {
                val key = id(element)
                if (key !in next) {
                    val cached = entries[key]
                    val retrying = keep && cached != null && retry[key] === cached
                    next[key] = if (keep && cached != null && !retrying) cached
                    else lookup(key, retrying, trace?.current()).also { start += it.task }
                }
            }
        }
        val removed = entries.filter { (key, entry) -> next[key] !== entry }
        entries = next
        removed.values.forEach { it.task.cancel() }
        if (reset) {
            failure = null
            output.value = Signal(Update(), Revision(output.value.revision.reset + 1))
        }
        remaining = entries.values.count { it.result == null }
        if (remaining > 0 && pending == null) pending = CompletableDeferred()
        publish(current)
        return start
    }

    private fun lookup(key: ID, retry: Boolean, op: OperationId?): Lookup<Related> {
        val entry = Lookup<Related>()
        entry.task = scope.launch(op ?: EmptyCoroutineContext, start = CoroutineStart.LAZY) {
            val attempt = if (DIAGNOSTICS) Continuum.newId() else ""
            diagnostic("relationship", op, trace = true) { "resolving lookup=$attempt retry=$retry" }
            val result = runCatching {
                val value = withContext(Dispatchers.Default) {
                    validate()
                    ensureActive()
                    runCatching { resolve(key) }
                }.getOrThrow()
                ensureActive()
                value
            }
            val failure = result.exceptionOrNull()
            diagnostic("relationship", op, trace = failure == null) {
                if (failure == null) "resolved lookup=$attempt"
                else "lookup ${failure.status()} lookup=$attempt error=${failure::class.simpleName}"
            }
            validate()
            ensureActive()
            val complete = synchronized(lock) {
                if (entries[key] !== entry) return@launch
                entry.result = result
                --remaining == 0
            }
            // An equal stored edit can replace the mapped root without a second event.
            // Reconcile against the latest records before completing the waiting load.
            if (complete) observe()
        }
        return entry
    }

    // Only complete pairs become visible. An obsolete lookup may never replace a newer root.
    private fun publish(current: Signal<Root>) {
        val old = output.value
        var value = old.update.value
        var revision = old.revision
        if (remaining == 0) {
            failure = entries.values.firstNotNullOfOrNull { it.result?.exceptionOrNull() }
            if (failure == null) {
                value = current.update.value.map { elements ->
                    ResolvedSnapshot(elements, entries.mapValues { checkNotNull(it.value.result).getOrThrow() })
                }
                revision = revision.copy(refresh = current.revision.refresh)
            }
            val done = pending
            pending = null
            output.value = Signal(Update(value, failure), revision, current.errors + listOfNotNull(failure))
            done?.complete(Unit)
        } else {
            output.value = Signal(old.update, revision, current.errors + listOfNotNull(failure))
        }
    }
}
