package com.mtzaquia.continuum

import kotlin.time.Duration
import kotlin.time.TimeMark

/** A bucket's load policies and pagination are independent capabilities. */
sealed interface LoadingKind {
    sealed interface LocalOnly : LoadingKind
    sealed interface WithRemote : LoadingKind
    sealed interface Paginated : LoadingKind

    data object Local : LocalOnly
    data object LocalPaginated : LocalOnly, Paginated
    data object Remote : WithRemote
    data object RemotePaginated : WithRemote, Paginated
}

sealed interface LoadPolicy {
    sealed interface LocalOnly : LoadPolicy
    data object Automatic : LocalOnly
    data object Local : LocalOnly
    data object Remote : LoadPolicy
}

data class PaginationState(val isLoadingNextPage: Boolean = false, val hasNextPage: Boolean = false)
data class Page<T, C : Any>(val value: T, val next: C?)

internal typealias Fetch<T> = suspend () -> Response<T>
internal data class Response<out T>(val value: T, val next: Fetch<T>? = null)
internal data class Checkpoint<T>(val validated: TimeMark, val next: Fetch<T>?)

class RemoteSource<T, R : LoadingKind.WithRemote> private constructor(
    internal val kind: R,
    internal val staleAfter: Duration?,
    internal val fetch: Fetch<T>,
) {
    init { require(staleAfter == null || !staleAfter.isNegative()) { "Negative staleAfter" } }

    companion object {
        fun <T> snapshot(staleAfter: Duration? = null, load: suspend () -> T) =
            RemoteSource(LoadingKind.Remote, staleAfter) { Response(load()) }

        fun <T, C : Any> initial(
            staleAfter: Duration? = null,
            first: suspend () -> Page<T, C>,
            next: suspend (C) -> Page<T, C>,
        ) = RemoteSource(LoadingKind.RemotePaginated, staleAfter, pageFetch(first, next))
    }
}

internal fun <T, C : Any> pageFetch(
    first: suspend () -> Page<T, C>,
    next: suspend (C) -> Page<T, C>,
): Fetch<T> {
    fun response(page: Page<T, C>): Response<T> {
        val cursor = page.next
        return Response(page.value, if (cursor == null) null else suspend { response(next(cursor)) })
    }
    return { response(first()) }
}
