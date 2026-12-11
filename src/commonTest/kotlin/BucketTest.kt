package com.mtzaquia.continuum

import kotlinx.coroutines.CoroutineStart
import kotlinx.coroutines.async
import kotlinx.coroutines.flow.take
import kotlinx.coroutines.flow.toList
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import kotlin.test.Test
import kotlin.test.assertEquals

class BucketTest {
    @Test
    fun lateSubscribersEachReceiveTheLatestSnapshotAndTheNextUpdate() = runBlocking {
        withTimeout(5_000) {
            val bucket = Bucket<String>()
            bucket.receiveValue("older")
            bucket.receiveValue("latest")

            // Both collectors subscribe and receive the replay before we publish again.
            val first = async(start = CoroutineStart.UNDISPATCHED) { bucket.snapshots.take(2).toList() }
            val second = async(start = CoroutineStart.UNDISPATCHED) { bucket.snapshots.take(2).toList() }
            bucket.receiveValue("next")

            val expected = listOf("latest", "next").map { BucketSnapshot(SnapshotValue.Available(it)) }
            assertEquals(expected, first.await())
            assertEquals(expected, second.await())
        }
    }

    @Test
    fun failedInitialLoadAndRetryExposeTheLatestError() {
        val bucket = Bucket<String>()
        val first = IllegalStateException("initial")
        val retry = IllegalStateException("retry")

        bucket.receiveError(first)
        assertEquals(BucketSnapshot<String>(error = first), bucket.snapshots.value)
        bucket.receiveError(retry)
        assertEquals(BucketSnapshot<String>(error = retry), bucket.snapshots.value)
    }

    @Test
    fun aSuccessfulReadAfterAFailedRefreshReplacesTheValueAndClearsTheError() {
        val bucket = Bucket<String>()
        val error = IllegalStateException("offline")
        bucket.receiveValue("cached")
        bucket.receiveError(error)
        assertEquals(BucketSnapshot(SnapshotValue.Available("cached"), error), bucket.snapshots.value)

        bucket.receiveValue("updated")
        assertEquals(BucketSnapshot(SnapshotValue.Available("updated")), bucket.snapshots.value)
    }

    @Test
    fun aSuccessfulNullRemainsAvailableUntilReset() {
        val bucket = Bucket<String?>()
        val empty = BucketSnapshot<String?>()
        val loaded = BucketSnapshot<String?>(SnapshotValue.Available(null))
        val error = IllegalStateException("offline")

        assertEquals(empty, bucket.snapshots.value)
        bucket.receiveValue(null)
        assertEquals(loaded, bucket.snapshots.value)
        bucket.receiveError(error)
        assertEquals(loaded.copy(error = error), bucket.snapshots.value)
        bucket.reset()
        assertEquals(empty, bucket.snapshots.value)
    }
}
