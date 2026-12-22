package com.mtzaquia.continuum

import com.mtzaquia.continuum.Availability.*
import kotlinx.coroutines.*
import kotlinx.coroutines.flow.*
import kotlin.test.*
import kotlin.time.Duration.Companion.seconds
import kotlin.time.TestTimeSource

internal fun scenario(block: suspend CoroutineScope.() -> Unit) = runBlocking {
    withTimeout(10_000, block)
}

class BucketTest {
    @Test fun coalescedResetBeforeEqualReplacementIsObservable() = bucketScenario {
        val bucket = Bucket(remote = RemoteSource.snapshot { 1 }).tested(::Mapped)
        bucket.load()
        val observing = CompletableDeferred<Unit>()
        val resume = CompletableDeferred<Unit>()
        val updates = async {
            bucket.updates.onEach {
                if (observing.complete(Unit)) resume.await()
            }.take(3).toList()
        }
        observing.await()
        bucket.reset()
        bucket.load()
        resume.complete(Unit)
        assertEquals(listOf(Update(Available(1)), Update(), Update(Available(1))), updates.await())
    }

    @Test fun customStoreCanReturnPresentNullAndThenMiss() = bucketScenario {
        var stored: Availability<Int?> = Available(null)
        val bucket = Bucket(LocalSource.read({ stored }) { it.payload }).tested(::Mapped)
        bucket.load()
        assertNull(bucket.value.get())
        stored = Unavailable
        bucket.load(LoadPolicy.Local)
        assertEquals(Unavailable, bucket.value)
        assertNull(bucket.error)
    }

    @Test fun memoryKeepsAvailableNullDistinctFromReset() = bucketScenario {
        val local = LocalSource.memory<String?>(initialValue = null)
        val bucket = Bucket(local).tested(::Mapped)
        assertTrue(bucket.isLoaded)
        assertNull(bucket.value.get())
        assertEquals(Available(null), bucket.snapshots.first().value)
        bucket.reset()
        bucket.load()
        assertFalse(bucket.isLoaded)
        assertFailsWith<UnavailableException> { bucket.value.get() }
        assertTrue(Bucket(local).tested(::Mapped).isLoaded)
        assertEquals(Unavailable, Bucket<String?>().tested(::Mapped).value)
    }

    @Test fun subscribersReplayAndRemainAliveAcrossReset() = bucketScenario {
        var next = "latest"
        val bucket = Bucket(remote = RemoteSource.snapshot { next }).tested(::Mapped)
        val first = async(Dispatchers.Unconfined) { bucket.updates.take(3).toList() }
        bucket.load()
        val second = async(Dispatchers.Unconfined) { bucket.snapshots.take(3).toList() }
        bucket.reset()
        bucket.reset()
        next = "after"
        bucket.load()
        val expected = listOf(Update(Available("latest")), Update(), Update(Available("after")))
        assertEquals(expected, first.await())
        assertEquals(expected, second.await())
    }

    @Test fun errorsRetainLastSuccessAndRecover() = bucketScenario {
        var result: Result<String?> = Result.failure(IllegalStateException("initial"))
        val bucket = Bucket(remote = RemoteSource.snapshot { result.getOrThrow() }).tested(::Mapped)
        repeat(2) {
            bucket.load()
            assertEquals(Unavailable, bucket.value)
            assertSame(result.exceptionOrNull(), bucket.error)
            result = Result.failure(IllegalStateException("retry"))
        }
        result = Result.success(null)
        bucket.load()
        assertNull(bucket.error)
        result = Result.failure(IllegalStateException("offline"))
        bucket.load(LoadPolicy.Remote)
        assertEquals(Available(null), bucket.value)
        assertSame(result.exceptionOrNull(), bucket.error)
        result = Result.success("new")
        bucket.load(LoadPolicy.Remote)
        assertEquals(Update(Available("new")), bucket.snapshots.value)
    }

    @Test fun customStorageCommitsCanonicalValueAndReadsExplicitly() = bucketScenario {
        var disk: Availability<String> = Available("cache")
        var reads = 0
        val local = LocalSource.read({ reads++; disk }) { change ->
            change.payload.map { it.uppercase() }.also { disk = it }
        }
        val bucket = Bucket(local = local, remote = RemoteSource.snapshot { "fresh" }).tested(::Mapped)
        bucket.load()
        assertEquals("cache", bucket.value.get())
        disk = Available("external")
        bucket.load()
        assertEquals(1, reads)
        bucket.load(LoadPolicy.Local)
        assertEquals("external", bucket.value.get())
        bucket.load(LoadPolicy.Remote)
        assertEquals("FRESH", bucket.value.get())
        assertEquals(2, reads)
        bucket.reset()
        assertEquals(Unavailable, disk)
        bucket.load()
        assertEquals("FRESH", bucket.value.get())
    }

    @Test fun localReadFailureStopsAutomaticAndHitPreservesRemoteFailure() = bucketScenario {
        var failure = true
        var fetched = false
        val bucket = Bucket(
            local = LocalSource.read({ check(!failure); Available(7) }) { it.payload },
            remote = RemoteSource.snapshot<Int> { fetched = true; error("offline") },
        ).tested(::Mapped)
        bucket.load()
        assertFalse(fetched)
        failure = false
        bucket.load()
        assertNull(bucket.error)
        bucket.load(LoadPolicy.Remote)
        bucket.load(LoadPolicy.Local)
        assertEquals("offline", bucket.error?.message)
        assertEquals(7, bucket.value.get())
    }

    @Test fun freshnessIsPerBucketAndLocalReadsDoNotRenewIt() = bucketScenario {
        val time = TestTimeSource()
        var calls = 0
        var reads = 0
        val local = LocalSource.read({ reads++; Available(0) }) { it.payload }
        val remote = RemoteSource.snapshot(10.seconds) { ++calls }
        val original = Bucket(remote, local)
        val bucket = original.tested(::Mapped)
        original.clock = time
        bucket.load()
        assertEquals(1, bucket.value.get())
        time += 9.seconds
        bucket.load(LoadPolicy.Local)
        bucket.load()
        assertEquals(0, bucket.value.get())
        time += 1.seconds
        bucket.load()
        assertEquals(2, bucket.value.get())
        assertEquals(2, reads)
        Bucket(remote, local).tested(::Mapped).load()
        assertEquals(3, calls)
        assertFailsWith<IllegalArgumentException> { RemoteSource.snapshot((-1).seconds) { 0 } }
    }

    @Test fun invalidationClearsMemoryWithoutRestoringSeed() = bucketScenario {
        val generation = MutableStateFlow(0)
        val original = Bucket(LocalSource.memory(3), invalidationKey = generation)
        val bucket = original.tested(::Mapped)
        generation.value++
        bucket.snapshots.first { !it.value.isAvailable }
        bucket.load()
        assertEquals(Unavailable, bucket.value)
        original.close()
        generation.subscriptionCount.first { it == 0 }
    }

    @Test fun failedInvalidationStaysEmptyUntilAQueuedReadAndAcceptsAnotherKey() = bucketScenario {
        val generation = MutableStateFlow(0)
        val firstReset = CompletableDeferred<Unit>()
        var resets = 0
        val reading = CompletableDeferred<Unit>()
        val releaseRead = CompletableDeferred<Unit>()
        val local = LocalSource.read({
            if (firstReset.isCompleted) {
                reading.complete(Unit)
                releaseRead.await()
            }
            Available(7)
        }) { request ->
            check(request == LocalWrite.Reset)
            if (++resets == 1) {
                firstReset.await()
                error("Reset rejected")
            }
            Unavailable // Retain the stored value for the next local read.
        }
        Bucket(local, invalidationKey = generation).use { owner ->
            val bucket = owner.tested(::Mapped)
            bucket.load()
            val updates = bucket.updates.take(5).produceIn(this)
            assertEquals(Available(7), updates.receive().value)

            generation.value++
            assertTrue(updates.receive().idle)
            val queued = async(start = CoroutineStart.UNDISPATCHED) { bucket.load(LoadPolicy.Local) }
            assertFalse(queued.isCompleted)
            firstReset.complete(Unit)
            reading.await()
            assertTrue(bucket.snapshots.value.idle)
            releaseRead.complete(Unit)
            queued.await()
            assertEquals(Available(7), updates.receive().value)

            generation.value++
            assertTrue(updates.receive().idle)
            bucket.load(LoadPolicy.Local)
            assertEquals(Available(7), updates.receive().value)
            assertEquals(2, resets)
        }
        generation.subscriptionCount.first { it == 0 }
    }

    @Test fun invalidCommitFailsTheLoad() = bucketScenario {
        val bucket = Bucket(
            remote = RemoteSource.snapshot { 1 },
            local = LocalSource.read({ Unavailable }) { Unavailable },
        ).tested(::Mapped)
        bucket.load()
        assertIs<InconsistentStoredAvailability>(bucket.error)
        assertFalse(bucket.isLoaded)
    }
}
