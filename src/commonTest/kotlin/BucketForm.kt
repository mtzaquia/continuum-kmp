package com.mtzaquia.continuum

import kotlinx.coroutines.CoroutineScope

internal class BucketScenario(
    scope: CoroutineScope,
    private val mapped: Boolean,
) : CoroutineScope by scope {
    // Let Kotlin infer the capabilities shared by the owner and its identity view.
    // Passing ::Mapped selects the concrete bucket or partition overload at the call site.
    fun <View, Owner : View, Value> Owner.tested(
        map: (Owner, (Value) -> Value) -> View,
    ): View = if (mapped) map(this) { it } else this
}

internal fun bucketScenario(block: suspend BucketScenario.() -> Unit) {
    for (mapped in listOf(false, true)) {
        try {
            scenario { BucketScenario(this, mapped).block() }
        } catch (failure: Throwable) {
            throw AssertionError(if (mapped) "Identity-mapped bucket" else "Direct bucket", failure)
        }
    }
}
