package com.mtzaquia.continuum

import kotlinx.atomicfu.locks.SynchronizedObject
import kotlinx.atomicfu.locks.synchronized
import kotlinx.coroutines.*
import kotlinx.coroutines.flow.MutableStateFlow

data class ResolvedSnapshot<out Root, ID, out Related>(val root: Root, val related: Map<ID, Related>)

/** The supplied scope owns observation and lookups, independently of any one load caller. */
fun <Item, Root : Collection<Item>, ID, Related> Input<Root>.resolving(
    scope: CoroutineScope,
    id: (Item) -> ID,
    resolve: suspend (ID) -> Related,
): Input<ResolvedSnapshot<Root, ID, Related>> = Relationship(this, scope, id, resolve).input()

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
    private val output = MutableStateFlow(Signal<ResolvedSnapshot<Root, ID, Related>>(Update()))
    private var root: Signal<Root>? = null
    private var entries = mapOf<ID, Lookup<Related>>()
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

    fun input() = Input({ output.value }, output) { session ->
        session.visit(this) {
            scope.ensureActive()
            val failed = synchronized(lock) { entries.filterValues { it.result?.isFailure == true } }
            source.load(session)
            scope.ensureActive()
            observe(failed)
            while (true) {
                scope.ensureActive()
                val wait = synchronized(lock) { pending } ?: break
                wait.await()
                observe()
            }
        }
    }

    private fun observe(retry: Map<ID, Lookup<Related>> = emptyMap()) {
        val tasks = synchronized(lock) {
            val current = source.read()
            val old = root
            if (old == current && retry.isEmpty()) return
            root = current
            val reset = old?.revision?.reset != current.revision.reset || !current.update.value.isAvailable
            val keep = !reset && old.revision == current.revision
            val next = linkedMapOf<ID, Lookup<Related>>()
            val value = current.update.value
            if (value is Availability.Available) {
                for (element in value.value) {
                    val key = id(element)
                    if (key !in next) {
                        val cached = entries[key]
                        next[key] = if (keep && cached != null && retry[key] !== cached) cached else lookup(key)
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
            if (entries.values.any { it.result == null } && pending == null) pending = CompletableDeferred()
            publish()
            entries.values.map { it.task }
        }
        tasks.forEach { it.start() }
    }

    private fun lookup(key: ID): Lookup<Related> {
        val entry = Lookup<Related>()
        entry.task = scope.launch(start = CoroutineStart.LAZY) {
            val result = runCatching { coroutineScope { resolve(key) } }
            ensureActive()
            synchronized(lock) {
                if (entries[key] === entry) {
                    entry.result = result
                    publish()
                }
            }
        }
        return entry
    }

    // Only complete pairs become visible. An obsolete lookup may never replace a newer root.
    private fun publish() {
        val current = root ?: return
        if (current != source.read()) return
        val old = output.value
        var value = old.update.value
        var revision = old.revision
        if (entries.values.none { it.result == null }) {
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
            output.value = old.copy(errors = current.errors + listOfNotNull(failure))
        }
    }
}
