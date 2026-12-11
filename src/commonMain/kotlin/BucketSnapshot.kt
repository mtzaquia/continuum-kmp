package com.mtzaquia.continuum

/** The last successful value and the latest load error since the bucket was created or reset. */
data class BucketSnapshot<out T>(
    val value: SnapshotValue<T> = SnapshotValue.Unavailable,
    val error: Throwable? = null,
)

/** Whether a source has supplied a value since the last reset. */
sealed class SnapshotValue<out T> {
    data object Unavailable : SnapshotValue<Nothing>()

    /** A successful read, including one that returned null for a nullable T. */
    data class Available<out T>(val value: T) : SnapshotValue<T>()
}
