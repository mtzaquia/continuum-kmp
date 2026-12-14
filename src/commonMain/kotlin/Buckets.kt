package com.mtzaquia.continuum

import kotlin.jvm.JvmName

fun <T> Bucket(local: LocalSource<T> = LocalSource.memory(), name: String = "Bucket") =
    Bucket<T, Nothing, RemoteKind.None>(name, local, null) { it }

fun <T, Op> Bucket(
    local: LocalSource<T> = LocalSource.memory(),
    name: String = "Bucket",
    mutate: (Op) -> MutationPlan<T>,
) = Bucket<T, Op, RemoteKind.None>(name, local, null, mutate)

fun <T> Bucket(
    remote: RemoteSource<T, RemoteKind.Snapshot>,
    local: LocalSource<T> = LocalSource.memory(),
    name: String = "Bucket",
) = Bucket<T, Nothing, RemoteKind.Snapshot>(name, local, remote) { it }

fun <T, Op> Bucket(
    remote: RemoteSource<T, RemoteKind.Snapshot>,
    local: LocalSource<T> = LocalSource.memory(),
    name: String = "Bucket",
    mutate: (Op) -> MutationPlan<T>,
) = Bucket<T, Op, RemoteKind.Snapshot>(name, local, remote, mutate)

fun <T> Bucket(
    remote: RemoteSource<T, RemoteKind.Paginated>,
    local: PaginatedLocalSource<T>,
    name: String = "Bucket",
) = PaginatedBucket<T, Nothing, RemoteKind.Paginated>(name, local.local, remote) { it }

fun <T, Op> Bucket(
    remote: RemoteSource<T, RemoteKind.Paginated>,
    local: PaginatedLocalSource<T>,
    name: String = "Bucket",
    mutate: (Op) -> MutationPlan<T>,
) = PaginatedBucket<T, Op, RemoteKind.Paginated>(name, local.local, remote, mutate)

// An indexed list is also a List. Project only this read-only fallback so the
// exact IdentifiedList overload wins when the caller supplies pages inline.
fun <E> Bucket(remote: RemoteSource<out List<E>, RemoteKind.Paginated>, name: String = "Bucket") =
    PaginatedBucket<List<E>, Nothing, RemoteKind.Paginated>(name, PaginatedLocalSource.list<E>().local, remote) { it }

fun <E, Op> Bucket(
    remote: RemoteSource<List<E>, RemoteKind.Paginated>,
    name: String = "Bucket",
    mutate: (Op) -> MutationPlan<List<E>>,
) = Bucket(remote, PaginatedLocalSource.list(), name, mutate)

@JvmName("identifiedBucket")
fun <ID, E> Bucket(
    remote: RemoteSource<IdentifiedList<ID, E>, RemoteKind.Paginated>,
    name: String = "Bucket",
) = Bucket(remote, PaginatedLocalSource.identified(), name)

@JvmName("mutableIdentifiedBucket")
fun <ID, E, Op> Bucket(
    remote: RemoteSource<IdentifiedList<ID, E>, RemoteKind.Paginated>,
    name: String = "Bucket",
    mutate: (Op) -> MutationPlan<IdentifiedList<ID, E>>,
) = Bucket(remote, PaginatedLocalSource.identified(), name, mutate)

suspend fun Bucket<*, *, RemoteKind.None>.load(policy: LoadPolicy.LocalOnly) = request(policy)
suspend fun <R : RemoteKind.Loading> Bucket<*, *, R>.load(policy: LoadPolicy) = request(policy)
/** Throws page failures directly. The snapshot load error and retry cursor survive a failed page. */
suspend fun Bucket<*, *, RemoteKind.Paginated>.loadNext() = requestPage()
val Bucket<*, *, RemoteKind.Paginated>.pagination get() = pageState.value
val Bucket<*, *, RemoteKind.Paginated>.paginationStates get() = pageState
