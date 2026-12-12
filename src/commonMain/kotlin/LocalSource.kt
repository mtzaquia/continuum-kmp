package com.mtzaquia.continuum

import kotlinx.coroutines.flow.Flow

sealed class LocalWrite<out T>(val payload: Availability<T>) {
    data class InitialPage<T>(val value: T) : LocalWrite<T>(Availability.Available(value))
    data class NextPage<T>(val value: T) : LocalWrite<T>(Availability.Available(value))
    data class Replace<T>(val value: T) : LocalWrite<T>(Availability.Available(value))
    data object Clear : LocalWrite<Nothing>(Availability.Unavailable)
}

internal fun <T> Availability<T>.write(): LocalWrite<T> = when (this) {
    is Availability.Available -> LocalWrite.Replace(value)
    Availability.Unavailable -> LocalWrite.Clear
}

internal class Store<T>(
    val read: suspend () -> Availability<T>,
    val write: suspend (LocalWrite<T>) -> Availability<T>,
)

class LocalSource<T> internal constructor(
    internal val initial: Availability<T> = Availability.Unavailable,
    internal val invalidations: Flow<*>? = null,
    internal val store: Store<T>? = null,
    internal val append: ((T, T) -> T)? = null,
) {
    companion object {
        fun <T> memory(): LocalSource<T> = LocalSource()

        fun <T> memory(invalidations: Flow<*>): LocalSource<T> =
            LocalSource(invalidations = invalidations)

        fun <T> memory(initialValue: T, invalidations: Flow<*>? = null): LocalSource<T> =
            LocalSource(Availability.Available(initialValue), invalidations)

        fun <T> read(
            read: suspend () -> Availability<T>,
            write: suspend (Availability<T>) -> Availability<T>,
        ): LocalSource<T> = LocalSource(store = Store(read) { write(it.payload) })
    }
}

/** A page store must specify how to merge subsequent pages. */
class PaginatedLocalSource<T> private constructor(internal val local: LocalSource<T>) {
    companion object {
        fun <T> read(
            read: suspend () -> Availability<T>,
            write: suspend (LocalWrite<T>) -> Availability<T>,
        ) = PaginatedLocalSource(LocalSource(store = Store(read, write)))

        fun <T> memory(
            initial: Availability<T> = Availability.Unavailable,
            invalidations: Flow<*>? = null,
            append: (T, T) -> T,
        ) = PaginatedLocalSource(LocalSource(initial, invalidations, append = append))

        fun <E> list(initial: Availability<List<E>> = Availability.Unavailable, invalidations: Flow<*>? = null) =
            memory(initial, invalidations) { current, page -> current + page }

        fun <ID, E> identified(
            initial: Availability<IdentifiedList<ID, E>> = Availability.Unavailable,
            invalidations: Flow<*>? = null,
        ) = memory(initial, invalidations) { current, page -> current.appending(page) }
    }
}
