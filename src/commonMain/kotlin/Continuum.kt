package com.mtzaquia.continuum

import kotlinx.atomicfu.atomic

/** Opt-in diagnostics. Only use non-sensitive, static bucket names. */
object Continuum {
    enum class DebugLogLevel { Off, Normal, Trace }

    private val level = atomic(DebugLogLevel.Off)
    private val instances = atomic(0L)
    var debug: DebugLogLevel
        get() = level.value
        set(value) { level.value = value }

    internal fun newId() = instances.incrementAndGet()

    internal fun log(name: String, instance: Long, event: String, trace: Boolean) {
        val minimum = if (trace) DebugLogLevel.Trace else DebugLogLevel.Normal
        if (debug >= minimum) println("Continuum [$name#$instance] $event")
    }
}
