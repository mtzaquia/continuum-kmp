package com.mtzaquia.continuum

import kotlinx.coroutines.flow.Flow

/** Reset can retain the backing data. A replacement explicitly stores or removes it. */
sealed class LocalWrite<out T>(val payload: Availability<T>) {
    data class Replace<T>(val value: Availability<T>) : LocalWrite<T>(value)
    data object Reset : LocalWrite<Nothing>(Availability.Unavailable)
}

/** A page store returns the complete committed snapshot after merging a page. */
sealed class PaginatedLocalWrite<out T>(val payload: Availability<T>) {
    data class InitialPage<T>(val value: T) : PaginatedLocalWrite<T>(Availability.Available(value))
    data class NextPage<T>(val value: T) : PaginatedLocalWrite<T>(Availability.Available(value))
    data class Replace<T>(val value: Availability<T>) : PaginatedLocalWrite<T>(value)
    data object Reset : PaginatedLocalWrite<Nothing>(Availability.Unavailable)
}

internal class Store<T>(
    val read: suspend () -> Availability<T>,
    val write: suspend (PaginatedLocalWrite<T>) -> Availability<T>,
)

class LocalSource<T> internal constructor(
    internal val initial: Availability<T> = Availability.Unavailable,
    internal val invalidations: Flow<*>? = null,
    internal val store: Store<T>? = null,
    internal val append: ((T, T) -> T)? = null,
    internal val query: Fetch<T>? = null,
) {
    companion object {
        fun <T> memory(): LocalSource<T> = LocalSource()

        fun <T> memory(invalidations: Flow<*>): LocalSource<T> =
            LocalSource(invalidations = invalidations)

        fun <T> memory(initialValue: T, invalidations: Flow<*>? = null): LocalSource<T> =
            LocalSource(Availability.Available(initialValue), invalidations)

        fun <T> read(
            read: suspend () -> Availability<T>,
            write: suspend (LocalWrite<T>) -> Availability<T>,
        ): LocalSource<T> = read(read, null, write)

        /** Each event resets the bucket and sends [LocalWrite.Reset] to the store. */
        fun <T> read(
            read: suspend () -> Availability<T>,
            invalidations: Flow<*>?,
            write: suspend (LocalWrite<T>) -> Availability<T>,
        ): LocalSource<T> = LocalSource(invalidations = invalidations, store = Store(read) { request ->
            when (request) {
                is PaginatedLocalWrite.Replace -> write(LocalWrite.Replace(request.value))
                PaginatedLocalWrite.Reset -> write(LocalWrite.Reset)
                else -> error("Snapshot store cannot merge pages")
            }
        })
    }
}

/** A page store must specify how to merge subsequent pages. */
class PaginatedLocalSource<T> private constructor(internal val local: LocalSource<T>) {
    companion object {
        fun <T> read(
            read: suspend () -> Availability<T>,
            write: suspend (PaginatedLocalWrite<T>) -> Availability<T>,
        ): PaginatedLocalSource<T> = read(read, null, write)

        /** Each event resets the bucket and sends [PaginatedLocalWrite.Reset] to the store. */
        fun <T> read(
            read: suspend () -> Availability<T>,
            invalidations: Flow<*>?,
            write: suspend (PaginatedLocalWrite<T>) -> Availability<T>,
        ) = PaginatedLocalSource(LocalSource(invalidations = invalidations, store = Store(read, write)))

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

/** A local query owns the cursor. Only the accumulated snapshot lives in the bucket. */
class LocalPageSource<T> private constructor(internal val local: LocalSource<T>) {
    companion object {
        /** Append list pages in query order, retaining duplicates. */
        fun <E, C : Any> initial(
            first: suspend () -> Page<List<E>, C>,
            invalidations: Flow<*>? = null,
            next: suspend (C) -> Page<List<E>, C>,
        ) = initial(first, { a, b -> a + b }, invalidations, next)

        /** Index ordinary list pages with the same selector on every query. */
        fun <ID, E, C : Any> identified(
            id: (E) -> ID,
            first: suspend () -> Page<List<E>, C>,
            invalidations: Flow<*>? = null,
            next: suspend (C) -> Page<List<E>, C>,
        ) = identified({ first().identifiedBy(id) }, invalidations) { cursor -> next(cursor).identifiedBy(id) }

        /** Merge repeated IDs in place using the first page's selector. */
        fun <ID, E, C : Any> identified(
            first: suspend () -> Page<IdentifiedList<ID, E>, C>,
            invalidations: Flow<*>? = null,
            next: suspend (C) -> Page<IdentifiedList<ID, E>, C>,
        ) = initial(first, { a, b -> a.appending(b) }, invalidations, next)

        /** Supply the merge for a nested collection or custom snapshot. */
        fun <T, C : Any> initial(
            first: suspend () -> Page<T, C>,
            append: (T, T) -> T,
            invalidations: Flow<*>? = null,
            next: suspend (C) -> Page<T, C>,
        ): LocalPageSource<T> = LocalPageSource(
            LocalSource(invalidations = invalidations, append = append, query = pageFetch(first, next))
        )
    }
}
