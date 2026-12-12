package com.mtzaquia.continuum

import com.mtzaquia.continuum.Availability.*
import kotlinx.coroutines.*
import kotlinx.coroutines.flow.*
import kotlin.test.*

class ObservationTest {
    private fun counter() = Bucket(LocalSource.memory(0)) { n: Int -> MutationPlan.update { Available(n) } }

    @Test fun slowCollectorsBufferEveryPublishedUpdateIndependently() = scenario {
        val bucket = counter()
        Composition(Input(bucket)) { it }.use { derived ->
            val resume = CompletableDeferred<Unit>()
            val readers = listOf(bucket.updates, derived.updates, derived.updates).map { stream ->
                async(start = CoroutineStart.UNDISPATCHED) {
                    stream.onEach { resume.await() }.take(5).map { it.value.get() }.toList()
                }
            }
            for (i in 1..4) {
                bucket.mutate(i)
                derived.load()
            }
            assertEquals(4, derived.updates.first().value.get())
            resume.complete(Unit)
            readers.awaitAll().forEach { assertEquals((0..4).toList(), it) }
        }
    }

    @Test fun storageOwnsEqualInstancesWithoutRepeatingEqualSnapshots() = scenario {
        data class Record(val id: Int)
        val committed = Record(2)
        val bucket = Bucket(
            local = LocalSource.read({ Available(Record(1)) }) { Available(committed) },
            mutate = { record: Record -> MutationPlan.update { Available(record) } },
        )
        bucket.load()
        val seen = mutableListOf<Int>()
        val observer = launch(Dispatchers.Unconfined) { bucket.snapshots.collect { seen += it.value.get().id } }
        bucket.mutate(Record(2))
        assertSame(committed, bucket.value.get())
        assertSame(committed, bucket.snapshots.first().value.get())
        assertSame(committed, bucket.updates.first().value.get())
        assertSame(committed, bucket.snapshots.replayCache.single().value.get())
        observer.cancelAndJoin()
        assertEquals(listOf(1, 2), seen)
    }

    @Test fun initialIdleIsSilentAndLateSubscribersSkipHistoricalResets() = scenario {
        val bucket = Bucket<Int, Int> { n -> MutationPlan.update { Available(n) } }
        val events = mutableListOf<Update<Int>>()
        val observer = launch(Dispatchers.Unconfined) { bucket.updates.collect { events += it } }
        assertTrue(events.isEmpty())
        bucket.reset()
        assertTrue(events.isEmpty())
        observer.cancelAndJoin()

        val active = counter()
        val first = async(start = CoroutineStart.UNDISPATCHED) { active.updates.take(2).toList() }
        active.mutate(0)
        active.reset()
        active.reset()
        assertEquals(Unavailable, active.snapshots.first().value)
        val late = async(start = CoroutineStart.UNDISPATCHED) { active.updates.first() }
        assertFalse(late.isCompleted)
        active.close()
        assertEquals(listOf(Update(Available(0)), Update()), first.await())
        late.cancelAndJoin()
    }

    @Test fun resetAndFailureRemainSeparateWhenACollectorFallsBehind() = scenario {
        val error = IllegalStateException("offline")
        val bucket = Bucket(remote = RemoteSource.snapshot<Int> { throw error }, local = LocalSource.memory(2))
        val active = async(start = CoroutineStart.UNDISPATCHED) { bucket.updates.take(3).toList() }
        bucket.reset()
        assertFails { bucket.load() }
        assertEquals(listOf(Update(Available(2)), Update(), Update(error = error)), active.await())
        assertSame(error, bucket.updates.first().error)
    }
}
