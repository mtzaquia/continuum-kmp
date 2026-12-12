package com.mtzaquia.continuum

import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.flow.asStateFlow
import kotlinx.coroutines.flow.flow

sealed class Availability<out T> {
    data object Unavailable : Availability<Nothing>()
    data class Available<out T>(val value: T) : Availability<T>()

    val isAvailable get() = this is Available

    fun get(): T = when (this) {
        Unavailable -> throw UnavailableException()
        is Available -> value
    }

    inline fun <R> map(transform: (T) -> R): Availability<R> = when (this) {
        Unavailable -> Unavailable
        is Available -> Available(transform(value))
    }
}

class UnavailableException : NoSuchElementException("Snapshot unavailable")

data class Update<out T>(
    val value: Availability<T> = Availability.Unavailable,
    val error: Throwable? = null,
) {
    internal val idle get() = !value.isAvailable && error == null
}

enum class CompositionLoadPolicy { Automatic, Local, RemoteWhenAvailable }

interface UpdateSource<out T> {
    val snapshots: StateFlow<Update<T>>
    val latest get() = snapshots.value
    val value get() = latest.value
    val error get() = latest.error
    val isLoaded get() = value.isAvailable
    suspend fun loadForComposition(policy: CompositionLoadPolicy) {}
}

// A refresh can invalidate a relationship even when the new snapshot compares equal.
internal data class Revision(val reset: Long = 0, val refresh: Long = 0)

internal data class Signal<out T>(
    val update: Update<T>,
    val revision: Revision = Revision(),
    val errors: List<Throwable> = listOfNotNull(update.error),
)

internal class Publication<T>(initial: Update<T>) {
    private val current = MutableStateFlow(initial)
    val snapshots = current.asStateFlow()
    val signal = MutableStateFlow(Signal(initial))

    fun publish(update: Update<T>, reset: Boolean = false, refresh: Boolean = false,
                errors: List<Throwable> = listOfNotNull(update.error)) {
        val old = signal.value.revision
        val revision = Revision(if (reset) old.reset + 1 else old.reset, if (refresh) old.refresh + 1 else old.refresh)
        current.value = update
        signal.value = Signal(update, revision, errors)
    }

    // Like beta.3 iteration, skip initial idle and retain a coalesced reset boundary.
    val updates: Flow<Update<T>> = flow {
        var previous: Signal<T>? = null
        signal.collect { next ->
            val prior = previous
            val cleared = prior != null && !prior.update.idle &&
                (next.update.idle || prior.revision.reset != next.revision.reset)
            if (cleared) emit(Update())
            if (!next.update.idle && (cleared || prior?.update != next.update)) emit(next.update)
            previous = next
        }
    }
}
