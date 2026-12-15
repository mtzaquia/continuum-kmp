package com.mtzaquia.continuum

import kotlin.jvm.JvmName

fun <T> Bucket(local: LocalSource<T> = LocalSource.memory(), name: String = "Bucket") =
    LocalBucket<T, Nothing>(name, local) { it }

fun <T, Op> Bucket(
    local: LocalSource<T> = LocalSource.memory(),
    name: String = "Bucket",
    mutate: (Op) -> MutationPlan<T>,
) = LocalBucket<T, Op>(name, local, mutate)

fun <T> Bucket(local: LocalPageSource<T>, name: String = "Bucket") =
    LocalPaginatedBucket<T, Nothing>(name, local) { it }

fun <T, Op> Bucket(
    local: LocalPageSource<T>,
    name: String = "Bucket",
    mutate: (Op) -> MutationPlan<T>,
) = LocalPaginatedBucket<T, Op>(name, local, mutate)

fun <T> Bucket(
    remote: RemoteSource<T, LoadingKind.Remote>,
    local: LocalSource<T> = LocalSource.memory(),
    name: String = "Bucket",
) = RemoteBucket<T, Nothing>(name, local, remote) { it }

fun <T, Op> Bucket(
    remote: RemoteSource<T, LoadingKind.Remote>,
    local: LocalSource<T> = LocalSource.memory(),
    name: String = "Bucket",
    mutate: (Op) -> MutationPlan<T>,
) = RemoteBucket<T, Op>(name, local, remote, mutate)

fun <T> Bucket(
    remote: RemoteSource<T, LoadingKind.RemotePaginated>,
    local: PaginatedLocalSource<T>,
    name: String = "Bucket",
) = RemotePaginatedBucket<T, Nothing>(name, local, remote) { it }

fun <T, Op> Bucket(
    remote: RemoteSource<T, LoadingKind.RemotePaginated>,
    local: PaginatedLocalSource<T>,
    name: String = "Bucket",
    mutate: (Op) -> MutationPlan<T>,
) = RemotePaginatedBucket<T, Op>(name, local, remote, mutate)

// An indexed list is also a List. Project only this read-only fallback so the
// exact IdentifiedList overload wins when the caller supplies pages inline.
fun <E> Bucket(remote: RemoteSource<out List<E>, LoadingKind.RemotePaginated>, name: String = "Bucket") =
    RemotePaginatedBucket<List<E>, Nothing>(name, PaginatedLocalSource.list(), remote) { it }

// An inline page lambda can also fit IdentifiedList. Refine the candidates
// using the edit plan and prefer the indexed overload when both still fit.
@OptIn(kotlin.experimental.ExperimentalTypeInference::class)
@OverloadResolutionByLambdaReturnType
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

// Retain policy and page calls on explicitly widened bucket declarations.
suspend fun <R : LoadingKind.LocalOnly> Bucket<*, *, R>.load(policy: LoadPolicy.LocalOnly) = request(policy)
suspend fun <R : LoadingKind.WithRemote> Bucket<*, *, R>.load(policy: LoadPolicy) = request(policy)
/** Throws page failures directly. The snapshot load error and retry cursor survive a failed page. */
suspend fun Bucket<*, *, out LoadingKind.Paginated>.loadNext() = requestPage()
val Bucket<*, *, out LoadingKind.Paginated>.pagination get() = pageState.value
val Bucket<*, *, out LoadingKind.Paginated>.paginationStates get() = pageState
