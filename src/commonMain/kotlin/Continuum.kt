package com.mtzaquia.continuum

import kotlinx.atomicfu.atomic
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

internal suspend fun operationContext(): CoroutineContext =
    if (DIAGNOSTICS) currentCoroutineContext()[OperationId] ?: EmptyCoroutineContext else EmptyCoroutineContext

internal suspend inline fun <V> operation(crossinline work: suspend () -> V): V {
    if (!DIAGNOSTICS || Continuum.debug == Continuum.DebugLogLevel.Off ||
        currentCoroutineContext()[OperationId] != null) return work()
    return withContext(OperationId(Continuum.newId())) { runCatching { work() } }.getOrThrow()
}

internal fun String.escapedName() = replace("\\", "\\\\").replace("\"", "\\\"")
    .replace("\n", "\\n").replace("\r", "\\r").replace("\t", "\\t")

internal fun Duration?.secondsText() = this?.let { "${it.toDouble(DurationUnit.SECONDS)}s" } ?: "unlimited"

internal fun Published<*>.summary(): String {
    val value = update.value
    val count = if (value is Availability.Available) (value.value as? IdentifiedList<*, *>)?.size ?: 1 else 0
    return "count=$count established=${value.isAvailable} next-page=${checkpoint?.next != null}"
}
