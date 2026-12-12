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
    @Test fun coalescedResetBeforeEqualReplacementIsObservable() = scenario {
        val bucket = Bucket(remote = RemoteSource.snapshot { 1 })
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

    @Test fun customStoreCanReturnPresentNullAndThenMiss() = scenario {
        var stored: Availability<Int?> = Available(null)
        val bucket = Bucket(LocalSource.read({ stored }) { it })
        bucket.load()
        assertNull(bucket.value.get())
        stored = Unavailable
        bucket.load(LoadPolicy.Local)
        assertEquals(Unavailable, bucket.value)
        assertNull(bucket.error)
    }

    @Test fun memoryKeepsAvailableNullDistinctFromReset() = scenario {
        val local = LocalSource.memory<String?>(initialValue = null)
        val bucket = Bucket(local)
        assertTrue(bucket.isLoaded)
        assertNull(bucket.value.get())
        assertEquals(Available(null), bucket.snapshots.first().value)
        bucket.reset()
        bucket.load()
        assertFalse(bucket.isLoaded)
        assertFailsWith<UnavailableException> { bucket.value.get() }
        assertTrue(Bucket(local).isLoaded)
        assertEquals(Unavailable, Bucket<String?>().value)
    }

    @Test fun subscribersReplayAndRemainAliveAcrossReset() = scenario {
        var next = "latest"
        val bucket = Bucket(remote = RemoteSource.snapshot { next })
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

    @Test fun errorsRetainLastSuccessAndRecover() = scenario {
        var result: Result<String?> = Result.failure(IllegalStateException("initial"))
        val bucket = Bucket(remote = RemoteSource.snapshot { result.getOrThrow() })
        repeat(2) {
            assertFailsWith<IllegalStateException> { bucket.load() }
            assertEquals(Unavailable, bucket.value)
            assertSame(result.exceptionOrNull(), bucket.error)
            result = Result.failure(IllegalStateException("retry"))
        }
        result = Result.success(null)
        bucket.load()
        assertNull(bucket.error)
        result = Result.failure(IllegalStateException("offline"))
        assertFails { bucket.load(LoadPolicy.Remote) }
        assertEquals(Available(null), bucket.value)
        assertSame(result.exceptionOrNull(), bucket.error)
        result = Result.success("new")
        bucket.load(LoadPolicy.Remote)
        assertEquals(Update(Available("new")), bucket.latest)
    }

    @Test fun customStorageCommitsCanonicalValueAndReadsExplicitly() = scenario {
        var disk: Availability<String> = Available("cache")
        var reads = 0
        val local = LocalSource.read({ reads++; disk }) { change ->
            change.map { it.uppercase() }.also { disk = it }
        }
        val bucket = Bucket(local = local, remote = RemoteSource.snapshot { "fresh" })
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

    @Test fun localReadFailureStopsAutomaticAndHitPreservesRemoteFailure() = scenario {
        var failure = true
        var fetched = false
        val bucket = Bucket(
            local = LocalSource.read({ check(!failure); Available(7) }) { it },
            remote = RemoteSource.snapshot<Int> { fetched = true; error("offline") },
        )
        assertFails { bucket.load() }
        assertFalse(fetched)
        failure = false
        bucket.load()
        assertNull(bucket.error)
        assertFails { bucket.load(LoadPolicy.Remote) }
        bucket.load(LoadPolicy.Local)
        assertEquals("offline", bucket.error?.message)
        assertEquals(7, bucket.value.get())
    }

    @Test fun freshnessIsPerBucketAndLocalReadsDoNotRenewIt() = scenario {
        val time = TestTimeSource()
        var calls = 0
        var reads = 0
        val local = LocalSource.read({ reads++; Available(0) }) { it }
        val remote = RemoteSource.snapshot(10.seconds) { ++calls }
        val bucket = Bucket(remote, local)
        bucket.clock = time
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
        Bucket(remote, local).load()
        assertEquals(3, calls)
        assertFailsWith<IllegalArgumentException> { RemoteSource.snapshot((-1).seconds) { 0 } }
    }

    @Test fun invalidationClearsMemoryWithoutRestoringSeed() = scenario {
        val events = MutableSharedFlow<Unit>()
        val bucket = Bucket(LocalSource.memory(3, events))
        events.emit(Unit)
        bucket.snapshots.first { !it.value.isAvailable }
        bucket.load()
        assertEquals(Unavailable, bucket.value)
        bucket.close()
        events.subscriptionCount.first { it == 0 }
    }

    @Test fun invalidCommitFailsTheLoad() = scenario {
        val bucket = Bucket(
            remote = RemoteSource.snapshot { 1 },
            local = LocalSource.read({ Unavailable }) { Unavailable },
        )
        assertFailsWith<InconsistentStoredAvailability> { bucket.load() }
        assertIs<InconsistentStoredAvailability>(bucket.error)
        assertFalse(bucket.isLoaded)
    }
}
