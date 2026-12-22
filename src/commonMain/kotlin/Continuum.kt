package com.mtzaquia.continuum

import kotlinx.atomicfu.atomic
import kotlinx.atomicfu.locks.SynchronizedObject
import kotlinx.atomicfu.locks.synchronized
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.withContext
import kotlin.coroutines.AbstractCoroutineContextElement
import kotlin.coroutines.CoroutineContext
import kotlin.coroutines.EmptyCoroutineContext
import kotlin.time.Duration
import kotlin.time.DurationUnit

/** Opt-in diagnostics. Only use non-sensitive, static bucket names. */
object Continuum {
    enum class DebugLogLevel { Off, Normal, Trace }

    private val level = atomic(DebugLogLevel.Off)
    var debug: DebugLogLevel
        get() = level.value
        set(value) { level.value = value }

    private val identifiers = atomic(0L)
    internal fun newId() = identifiers.incrementAndGet().toString(16).uppercase().padStart(8, '0')
    internal val sink = atomic<(String) -> Unit>({ println(it) })

    internal inline fun emit(trace: Boolean, message: () -> String) {
        if (DIAGNOSTICS && debug >= (if (trace) DebugLogLevel.Trace else DebugLogLevel.Normal)) {
            sink.value(message())
        }
    }
}

internal class OperationId(val id: String) : AbstractCoroutineContextElement(Key) {
    companion object Key : CoroutineContext.Key<OperationId>
}

internal suspend inline fun operationContext(): CoroutineContext =
    if (DIAGNOSTICS) currentCoroutineContext()[OperationId] ?: EmptyCoroutineContext else EmptyCoroutineContext

internal suspend inline fun <V> operation(crossinline work: suspend () -> V): V {
    if (!DIAGNOSTICS || currentCoroutineContext()[OperationId] != null) return work()
    return withContext(OperationId(Continuum.newId())) { runCatching { work() } }.getOrThrow()
}

// StateFlow collectors run in their own coroutines. Attribute observation to a load
// only when there is a single active caller, without transferring its cancellation.
internal class LoadTrace(private val lock: SynchronizedObject) {
    private val active = mutableListOf<OperationId>()

    suspend fun <T> track(block: suspend () -> T): T {
        val id = currentCoroutineContext()[OperationId] ?: return block()
        synchronized(lock) { active.add(id) }
        return try { block() } finally { synchronized(lock) { active.remove(id) } }
    }

    fun current() = synchronized(lock) { active.singleOrNull() }
}

internal inline fun diagnostic(
    category: String, operation: OperationId?, trace: Boolean = false, message: () -> String,
) {
    Continuum.emit(trace) {
        val prefix = if (operation == null) "" else "[op:${operation.id}]"
        "[$category]$prefix ${message()}"
    }
}

internal fun Throwable.status() = if (this is CancellationException) "cancelled" else "failed"

internal fun String.escapedName() = replace("\\", "\\\\").replace("\"", "\\\"")
    .replace("\n", "\\n").replace("\r", "\\r").replace("\t", "\\t")

internal fun Duration?.secondsText() = this?.let { "${it.toDouble(DurationUnit.SECONDS)}s" } ?: "unlimited"

internal fun Availability<*>.countForLog() = when (this) {
    Availability.Unavailable -> 0
    is Availability.Available -> when (val items = value) {
        is List<*> -> items.size
        is Array<*> -> items.size
        else -> 1
    }
}

internal fun Published<*>.summary() =
    "count=${update.value.countForLog()} established=${update.value.isAvailable} next-page=${checkpoint?.next != null}"
