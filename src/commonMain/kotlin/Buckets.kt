package com.mtzaquia.continuum

import kotlin.jvm.JvmName

fun <T> Bucket(local: LocalSource<T> = LocalSource.memory(), name: String = "Bucket") =
    LocalBucket(name, local)

fun <T, M> Bucket(
    local: LocalSource<T> = LocalSource.memory(),
    name: String = "Bucket",
    mutations: MutationScope<T>.() -> M,
) = MutableLocalBucket(name, local, mutations)

fun <T> Bucket(local: LocalPageSource<T>, name: String = "Bucket") =
    LocalPaginatedBucket(name, local)

fun <T, M> Bucket(
    local: LocalPageSource<T>,
    name: String = "Bucket",
    mutations: MutationScope<T>.() -> M,
) = MutableLocalPaginatedBucket(name, local, mutations)

fun <T> Bucket(
    remote: RemoteSource<T, LoadingKind.Remote>,
    local: LocalSource<T> = LocalSource.memory(),
    name: String = "Bucket",
) = RemoteBucket(name, local, remote)

fun <T, M> Bucket(
    remote: RemoteSource<T, LoadingKind.Remote>,
    local: LocalSource<T> = LocalSource.memory(),
    name: String = "Bucket",
    mutations: RemoteMutationScope<T>.() -> M,
) = MutableRemoteBucket(name, local, remote, mutations)

fun <T> Bucket(
    remote: RemoteSource<T, LoadingKind.RemotePaginated>,
    local: PaginatedLocalSource<T>,
    name: String = "Bucket",
) = RemotePaginatedBucket(name, local, remote)

fun <T, M> Bucket(
    remote: RemoteSource<T, LoadingKind.RemotePaginated>,
    local: PaginatedLocalSource<T>,
    name: String = "Bucket",
    mutations: RemoteMutationScope<T>.() -> M,
) = MutableRemotePaginatedBucket(name, local, remote, mutations)

// An indexed list is also a List. Project only this read-only fallback so the
// exact IdentifiedList overload wins when the caller supplies pages inline.
fun <E> Bucket(remote: RemoteSource<out List<E>, LoadingKind.RemotePaginated>, name: String = "Bucket") =
    RemotePaginatedBucket<List<E>>(name, PaginatedLocalSource.list(), remote)

@JvmName("identifiedBucket")
fun <ID, E> Bucket(
    remote: RemoteSource<IdentifiedList<ID, E>, LoadingKind.RemotePaginated>,
    name: String = "Bucket",
) = Bucket(remote, PaginatedLocalSource.identified(), name)

@JvmName("mutableIdentifiedBucket")
fun <ID, E, M> Bucket(
    remote: RemoteSource<IdentifiedList<ID, E>, LoadingKind.RemotePaginated>,
    name: String = "Bucket",
    mutations: RemoteMutationScope<IdentifiedList<ID, E>>.() -> M,
) = Bucket(remote, PaginatedLocalSource.identified(), name, mutations)

// Retain policy and page calls on explicitly widened bucket declarations.
suspend fun <R : LoadingKind.LocalOnly> Bucket<*, R>.load(policy: LoadPolicy.LocalOnly) = request(policy)
fun <R : LoadingKind.WithRemote> Bucket<*, R>.markStale() = requestValidation()
suspend fun <R : LoadingKind.WithRemote> Bucket<*, R>.load(policy: LoadPolicy) = request(policy)
/** Throws page failures directly. The snapshot load error and retry cursor survive a failed page. */
suspend fun Bucket<*, out LoadingKind.Paginated>.loadNext() = requestPage()
val Bucket<*, out LoadingKind.Paginated>.pagination get() = pageState.value
val Bucket<*, out LoadingKind.Paginated>.paginationStates get() = pageState
