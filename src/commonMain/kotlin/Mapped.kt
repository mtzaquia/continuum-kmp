package com.mtzaquia.continuum

import kotlin.jvm.JvmName

/**
 * A lazy view of one bucket. Keep the view to share conversions across reads and collectors.
 * Use a pure, nonthrowing transform. It runs synchronously on the first reader's thread.
 * The original bucket owns all work and storage, including reset and close.
 */
open class MappedBucket<V, R : LoadingKind> internal constructor(
    internal val original: Bucket<*, R>,
    view: SnapshotView<V>,
) : Source<V>, Resetting by original {
    override val snapshots = view.snapshots
    override val updates = view.updates
    internal val signal = view.signal
    override val loading = original.loading
    override val error get() = original.error
    override val isLoaded get() = original.isLoaded
    override suspend fun load() = original.load()
}

open class MappedLocalBucket<V> internal constructor(
    bucket: LocalBucket<*>, view: SnapshotView<V>,
) : MappedBucket<V, LoadingKind.Local>(bucket, view), LocalLoading by bucket

class MappedMutableLocalBucket<V, M> internal constructor(
    bucket: MutableLocalBucket<*, M>, view: SnapshotView<V>,
) : MappedLocalBucket<V>(bucket, view), Mutating<M> by bucket

open class MappedRemoteBucket<V> internal constructor(
    bucket: RemoteBucket<*>, view: SnapshotView<V>,
) : MappedBucket<V, LoadingKind.Remote>(bucket, view), RemoteLoading by bucket

class MappedMutableRemoteBucket<V, M> internal constructor(
    bucket: MutableRemoteBucket<*, M>, view: SnapshotView<V>,
) : MappedRemoteBucket<V>(bucket, view), Mutating<M> by bucket

open class MappedLocalPaginatedBucket<V> internal constructor(
    bucket: LocalPaginatedBucket<*>, view: SnapshotView<V>,
) : MappedBucket<V, LoadingKind.LocalPaginated>(bucket, view), LocalLoading by bucket, PaginatedSource<V>, Paginating by bucket

class MappedMutableLocalPaginatedBucket<V, M> internal constructor(
    bucket: MutableLocalPaginatedBucket<*, M>, view: SnapshotView<V>,
) : MappedLocalPaginatedBucket<V>(bucket, view), Mutating<M> by bucket

open class MappedRemotePaginatedBucket<V> internal constructor(
    bucket: RemotePaginatedBucket<*>, view: SnapshotView<V>,
) : MappedBucket<V, LoadingKind.RemotePaginated>(bucket, view), RemoteLoading by bucket, PaginatedSource<V>, Paginating by bucket

class MappedMutableRemotePaginatedBucket<V, M> internal constructor(
    bucket: MutableRemotePaginatedBucket<*, M>, view: SnapshotView<V>,
) : MappedRemotePaginatedBucket<V>(bucket, view), Mutating<M> by bucket

// As with Bucket, explicitly widened declarations keep their loading and paging calls.
fun <T, V, R : LoadingKind> Mapped(bucket: Bucket<T, R>, transform: (T) -> V) =
    MappedBucket(bucket, bucket.mapped(transform))

suspend fun <R : LoadingKind.LocalOnly> MappedBucket<*, R>.load(policy: LoadPolicy.LocalOnly) = original.load(policy)
fun <R : LoadingKind.WithRemote> MappedBucket<*, R>.markStale() = original.markStale()
suspend fun <R : LoadingKind.WithRemote> MappedBucket<*, R>.load(policy: LoadPolicy) = original.load(policy)
suspend fun MappedBucket<*, out LoadingKind.Paginated>.loadNext() = original.loadNext()
val MappedBucket<*, out LoadingKind.Paginated>.pagination get() = original.pagination
val MappedBucket<*, out LoadingKind.Paginated>.paginationStates get() = original.paginationStates

fun <T, V> Mapped(bucket: LocalBucket<T>, transform: (T) -> V) =
    MappedLocalBucket(bucket, bucket.mapped(transform))

fun <T, V, M> Mapped(bucket: MutableLocalBucket<T, M>, transform: (T) -> V) =
    MappedMutableLocalBucket(bucket, bucket.mapped(transform))

fun <T, V> Mapped(bucket: RemoteBucket<T>, transform: (T) -> V) =
    MappedRemoteBucket(bucket, bucket.mapped(transform))

fun <T, V, M> Mapped(bucket: MutableRemoteBucket<T, M>, transform: (T) -> V) =
    MappedMutableRemoteBucket(bucket, bucket.mapped(transform))

fun <T, V> Mapped(bucket: LocalPaginatedBucket<T>, transform: (T) -> V) =
    MappedLocalPaginatedBucket(bucket, bucket.mapped(transform))

fun <T, V, M> Mapped(bucket: MutableLocalPaginatedBucket<T, M>, transform: (T) -> V) =
    MappedMutableLocalPaginatedBucket(bucket, bucket.mapped(transform))

fun <T, V> Mapped(bucket: RemotePaginatedBucket<T>, transform: (T) -> V) =
    MappedRemotePaginatedBucket(bucket, bucket.mapped(transform))

fun <T, V, M> Mapped(bucket: MutableRemotePaginatedBucket<T, M>, transform: (T) -> V) =
    MappedMutableRemotePaginatedBucket(bucket, bucket.mapped(transform))

fun <K, T, V, R : LoadingKind> Mapped(buckets: Partitioned<K, Bucket<T, R>>, transform: (T) -> V) =
    Partitioned { key: K -> Mapped(buckets[key], transform) }

@JvmName("mappedLocalBuckets")
fun <K, T, V> Mapped(buckets: Partitioned<K, LocalBucket<T>>, transform: (T) -> V) =
    Partitioned { key: K -> Mapped(buckets[key], transform) }

@JvmName("mappedMutableLocalBuckets")
fun <K, T, V, M> Mapped(buckets: Partitioned<K, MutableLocalBucket<T, M>>, transform: (T) -> V) =
    Partitioned { key: K -> Mapped(buckets[key], transform) }

@JvmName("mappedRemoteBuckets")
fun <K, T, V> Mapped(buckets: Partitioned<K, RemoteBucket<T>>, transform: (T) -> V) =
    Partitioned { key: K -> Mapped(buckets[key], transform) }

@JvmName("mappedMutableRemoteBuckets")
fun <K, T, V, M> Mapped(buckets: Partitioned<K, MutableRemoteBucket<T, M>>, transform: (T) -> V) =
    Partitioned { key: K -> Mapped(buckets[key], transform) }

@JvmName("mappedLocalPaginatedBuckets")
fun <K, T, V> Mapped(buckets: Partitioned<K, LocalPaginatedBucket<T>>, transform: (T) -> V) =
    Partitioned { key: K -> Mapped(buckets[key], transform) }

@JvmName("mappedMutableLocalPaginatedBuckets")
fun <K, T, V, M> Mapped(buckets: Partitioned<K, MutableLocalPaginatedBucket<T, M>>, transform: (T) -> V) =
    Partitioned { key: K -> Mapped(buckets[key], transform) }

@JvmName("mappedRemotePaginatedBuckets")
fun <K, T, V> Mapped(buckets: Partitioned<K, RemotePaginatedBucket<T>>, transform: (T) -> V) =
    Partitioned { key: K -> Mapped(buckets[key], transform) }

@JvmName("mappedMutableRemotePaginatedBuckets")
fun <K, T, V, M> Mapped(buckets: Partitioned<K, MutableRemotePaginatedBucket<T, M>>, transform: (T) -> V) =
    Partitioned { key: K -> Mapped(buckets[key], transform) }
