package com.mtzaquia.continuum

import com.mtzaquia.continuum.Availability.*
import kotlinx.coroutines.*
import kotlinx.coroutines.flow.*
import kotlin.test.*

class ObservationTest {
    private fun counter() = Bucket(LocalSource.memory(0)) { update { _, n: Int -> Available(n) } }

    @Test fun slowCollectorsBufferEveryPublishedUpdateIndependently() = bucketScenario {
        val bucket = counter().tested(::Mapped)
        Composition(Input(bucket)) { it }.use { derived ->
            val resume = CompletableDeferred<Unit>()
            val readers = listOf(bucket.updates, derived.updates, derived.updates).map { stream ->
                async(start = CoroutineStart.UNDISPATCHED) {
                    stream.onEach { resume.await() }.take(5).map { it.value.get() }.toList()
                }
            }
            for (i in 1..4) {
                bucket.mutations(i)
                derived.load()
            }
            assertEquals(4, derived.updates.first().value.get())
            resume.complete(Unit)
            readers.awaitAll().forEach { assertEquals((0..4).toList(), it) }
        }
    }

    @Test fun storageOwnsEqualInstancesWithoutRepeatingEqualSnapshots() = bucketScenario {
        data class Record(val id: Int)
        val optimistic = Record(2)
        val committed = Record(2)
        val writing = CompletableDeferred<Unit>()
        val finish = CompletableDeferred<Unit>()
        val bucket = Bucket(
            local = LocalSource.read({ Available(Record(1)) }) {
                writing.complete(Unit)
                finish.await()
                Available(committed)
            },
            mutations = { update { _, record: Record -> Available(record) } },
        ).tested(::Mapped)
        bucket.load()
        val seen = listOf(bucket.snapshots, bucket.updates).map { stream ->
            val records = mutableListOf<Record>()
            val observer = launch(Dispatchers.Unconfined) { stream.collect { records += it.value.get() } }
            observer to records
        }
        val edit = launch { bucket.mutations(optimistic) }
        writing.await()
        assertSame(optimistic, bucket.value.get())
        finish.complete(Unit)
        edit.join()
        assertSame(committed, bucket.value.get())
        assertSame(committed, bucket.snapshots.first().value.get())
        assertSame(committed, bucket.updates.first().value.get())
        assertSame(committed, bucket.snapshots.replayCache.single().value.get())
        for ((observer, records) in seen) {
            observer.cancelAndJoin()
            assertEquals(listOf(Record(1), optimistic), records)
            assertSame(optimistic, records.last())
        }
    }

    @Test fun initialIdleIsSilentAndLateSubscribersSkipHistoricalResets() = bucketScenario {
        val bucket = Bucket(LocalSource.memory<Int>()) { updateValue { _, n: Int -> n } }.tested(::Mapped)
        val events = mutableListOf<Update<Int>>()
        val observer = launch(Dispatchers.Unconfined) { bucket.updates.collect { events += it } }
        assertTrue(events.isEmpty())
        bucket.reset()
        assertTrue(events.isEmpty())
        observer.cancelAndJoin()

        val original = counter()
        val active = original.tested(::Mapped)
        val first = async(start = CoroutineStart.UNDISPATCHED) { active.updates.take(2).toList() }
        active.mutations(0)
        active.reset()
        active.reset()
        assertEquals(Unavailable, active.snapshots.first().value)
        val late = async(start = CoroutineStart.UNDISPATCHED) { active.updates.first() }
        assertFalse(late.isCompleted)
        original.close()
        assertEquals(listOf(Update(Available(0)), Update()), first.await())
        late.cancelAndJoin()
    }

    @Test fun resetAndFailureRemainSeparateWhenACollectorFallsBehind() = bucketScenario {
        val error = IllegalStateException("offline")
        val bucket = Bucket(remote = RemoteSource.snapshot<Int> { throw error }, local = LocalSource.memory(2)).tested(::Mapped)
        val active = async(start = CoroutineStart.UNDISPATCHED) { bucket.updates.take(3).toList() }
        bucket.reset()
        bucket.load()
        assertEquals(listOf(Update(Available(2)), Update(), Update(error = error)), active.await())
        assertSame(error, bucket.updates.first().error)
    }
}
