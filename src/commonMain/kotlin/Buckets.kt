package com.mtzaquia.continuum

import kotlin.jvm.JvmName

fun <T> Bucket(local: LocalSource<T> = LocalSource.memory(), name: String = "Bucket") =
    Bucket<T, Nothing, LoadingKind.Local>(name, local, null) { it }

fun <T, Op> Bucket(
    local: LocalSource<T> = LocalSource.memory(),
    name: String = "Bucket",
    mutate: (Op) -> MutationPlan<T>,
) = Bucket<T, Op, LoadingKind.Local>(name, local, null, mutate)

fun <T> Bucket(local: LocalPageSource<T>, name: String = "Bucket") =
    PaginatedBucket<T, Nothing, LoadingKind.LocalPaginated>(name, local.local, null) { it }

fun <T, Op> Bucket(
    local: LocalPageSource<T>,
    name: String = "Bucket",
    mutate: (Op) -> MutationPlan<T>,
) = PaginatedBucket<T, Op, LoadingKind.LocalPaginated>(name, local.local, null, mutate)

fun <T> Bucket(
    remote: RemoteSource<T, LoadingKind.Remote>,
    local: LocalSource<T> = LocalSource.memory(),
    name: String = "Bucket",
) = Bucket<T, Nothing, LoadingKind.Remote>(name, local, remote) { it }

fun <T, Op> Bucket(
    remote: RemoteSource<T, LoadingKind.Remote>,
    local: LocalSource<T> = LocalSource.memory(),
    name: String = "Bucket",
    mutate: (Op) -> MutationPlan<T>,
) = Bucket<T, Op, LoadingKind.Remote>(name, local, remote, mutate)

fun <T> Bucket(
    remote: RemoteSource<T, LoadingKind.RemotePaginated>,
    local: PaginatedLocalSource<T>,
    name: String = "Bucket",
) = PaginatedBucket<T, Nothing, LoadingKind.RemotePaginated>(name, local.local, remote) { it }

fun <T, Op> Bucket(
    remote: RemoteSource<T, LoadingKind.RemotePaginated>,
    local: PaginatedLocalSource<T>,
    name: String = "Bucket",
    mutate: (Op) -> MutationPlan<T>,
) = PaginatedBucket<T, Op, LoadingKind.RemotePaginated>(name, local.local, remote, mutate)

// An indexed list is also a List. Project only this read-only fallback so the
// exact IdentifiedList overload wins when the caller supplies pages inline.
fun <E> Bucket(remote: RemoteSource<out List<E>, LoadingKind.RemotePaginated>, name: String = "Bucket") =
    PaginatedBucket<List<E>, Nothing, LoadingKind.RemotePaginated>(name, PaginatedLocalSource.list<E>().local, remote) { it }

fun <E, Op> Bucket(
    remote: RemoteSource<List<E>, LoadingKind.RemotePaginated>,
    name: String = "Bucket",
    mutate: (Op) -> MutationPlan<List<E>>,
) = Bucket(remote, PaginatedLocalSource.list(), name, mutate)

@JvmName("identifiedBucket")
fun <ID, E> Bucket(
    remote: RemoteSource<IdentifiedList<ID, E>, LoadingKind.RemotePaginated>,
    name: String = "Bucket",
) = Bucket(remote, PaginatedLocalSource.identified(), name)

@JvmName("mutableIdentifiedBucket")
fun <ID, E, Op> Bucket(
    remote: RemoteSource<IdentifiedList<ID, E>, LoadingKind.RemotePaginated>,
    name: String = "Bucket",
    mutate: (Op) -> MutationPlan<IdentifiedList<ID, E>>,
) = Bucket(remote, PaginatedLocalSource.identified(), name, mutate)

suspend fun <R : LoadingKind.LocalOnly> Bucket<*, *, R>.load(policy: LoadPolicy.LocalOnly) = request(policy)
suspend fun <R : LoadingKind.WithRemote> Bucket<*, *, R>.load(policy: LoadPolicy) = request(policy)
/** Throws page failures directly. The snapshot load error and retry cursor survive a failed page. */
suspend fun Bucket<*, *, out LoadingKind.Paginated>.loadNext() = requestPage()
val Bucket<*, *, out LoadingKind.Paginated>.pagination get() = pageState.value
val Bucket<*, *, out LoadingKind.Paginated>.paginationStates get() = pageState
