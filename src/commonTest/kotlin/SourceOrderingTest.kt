package com.mtzaquia.continuum

import com.mtzaquia.continuum.Availability.*
import kotlinx.coroutines.*
import kotlinx.coroutines.flow.*
import kotlin.test.*

class SourceOrderingTest {
    @Test fun retainingStoreDistinguishesResetExplicitRemovalAndPresentNull() = bucketScenario {
        var disk: Availability<Int?> = Available(1)
        val bucket = Bucket(
            local = LocalSource.read({ disk }) { change ->
                when (change) {
                    LocalWrite.Reset -> Unavailable
                    is LocalWrite.Replace -> change.value.also { disk = it }
                }
            },
            mutations = { update { _, value: Availability<Int?> -> value } },
        ).tested(::Mapped)
        bucket.load()
        bucket.mutate(Available(null))
        assertEquals(Available(null), disk)
        bucket.reset()
        assertFalse(bucket.isLoaded)
        bucket.load()
        assertEquals(Available(null), bucket.value)
        bucket.mutate(Unavailable)
        assertEquals(Unavailable, disk)
        bucket.load()
        assertFalse(bucket.isLoaded)
    }

    @Test fun retainingResetUndoesAnUnconfirmedWriteBeforeResettingStorage() = bucketScenario {
        var disk: Availability<Int> = Available(1)
        val writes = mutableListOf<LocalWrite<Int>>()
        val entered = CompletableDeferred<Unit>()
        val finish = CompletableDeferred<Unit>()
        val bucket = Bucket(
            local = LocalSource.read({ disk }) { request ->
                writes += request
                if (request is LocalWrite.Replace) disk = request.value
                request.payload
            },
            remote = RemoteSource.snapshot { 1 },
            mutations = { updateValue({ _, value: Int -> value }) {
                entered.complete(Unit)
                finish.await()
                MutationConfirmation.Acknowledged
            } },
        ).tested(::Mapped)
        bucket.load()
        val edit = async { bucket.mutate(2) }
        entered.await()
        assertEquals(Available(2), disk)
        try { bucket.reset() } finally { finish.complete(Unit) }
        edit.await()
        assertEquals(listOf<LocalWrite<Int>>(
            LocalWrite.Replace(Available(2)), LocalWrite.Replace(Available(1)), LocalWrite.Reset,
        ), writes)
        bucket.load()
        assertEquals(1, bucket.value.get())
    }

    @Test fun reservedRefreshHidesAnOlderLocalResultAndFinishesAfterClearing() = bucketScenario {
        val reading = CompletableDeferred<Unit>()
        val releaseRead = CompletableDeferred<Unit>()
        val writing = CompletableDeferred<Unit>()
        val releaseWrite = CompletableDeferred<Unit>()
        val writes = mutableListOf<Availability<Int>>()
        var disk: Availability<Int> = Available(9)
        val original = Bucket(
            remote = RemoteSource.snapshot { 1 },
            local = LocalSource.read({
                reading.complete(Unit)
                releaseRead.await()
                disk
            }) {
                writing.complete(Unit)
                releaseWrite.await()
                writes += it.payload
                disk = it.payload
                disk
            },
        )
        val bucket = original.tested(::Mapped)
        val read = async { bucket.load(LoadPolicy.Local) }
        reading.await()
        val remote = async { bucket.load(LoadPolicy.Remote) }
        try {
            // The refresh reserves its commit before entering the serialized store.
            while (!original.isCommitting()) yield()
            releaseRead.complete(Unit)
            writing.await()
            read.await()
            assertFalse(bucket.isLoaded)
            assertTrue(bucket.isLoading)
            val reset = async(start = CoroutineStart.UNDISPATCHED) { bucket.reset() }
            assertFalse(reset.isCompleted)
            remote.await()
            assertFalse(bucket.isLoading)
            releaseWrite.complete(Unit)
            reset.await()
            assertTrue(bucket.snapshots.value.idle)
            assertEquals(listOf<Availability<Int>>(Available(1), Unavailable), writes)
        } finally {
            releaseRead.complete(Unit)
            releaseWrite.complete(Unit)
        }
    }

    @Test fun automaticLoadWaitsForPendingResetBeforeReadingDisk() = bucketScenario {
        var disk: Availability<Int> = Available(9)
        val clearing = CompletableDeferred<Unit>()
        val release = CompletableDeferred<Unit>()
        val bucket = Bucket(
            remote = RemoteSource.snapshot { 7 },
            local = LocalSource.read({ disk }) {
                if (it is LocalWrite.Reset) { clearing.complete(Unit); release.await() }
                disk = it.payload
                it.payload
            },
        ).tested(::Mapped)
        bucket.load()
        val reset = async { bucket.reset() }
        clearing.await()
        val next = async(start = CoroutineStart.UNDISPATCHED) { bucket.load() }
        assertFalse(next.isCompleted)
        release.complete(Unit)
        reset.await()
        next.await()
        assertEquals(7, bucket.value.get())
    }

    @Test fun sharedRefreshCommitsOnlyOncePerPartition() = bucketScenario {
        val start = List(2) { CompletableDeferred<Unit>() }
        val release = CompletableDeferred<Unit>()
        val calls = MutableStateFlow(0)
        val writes = MutableStateFlow(0)
        val parts = Partitioned { key: Int ->
            Bucket(
                remote = RemoteSource.snapshot {
                    calls.update { it + 1 }
                    start[key].complete(Unit)
                    release.await()
                    key
                },
                local = LocalSource.read({ Unavailable }) { writes.update { it + 1 }; it.payload },
            )
        }.tested(::Mapped)
        val loads = List(16) { i ->
            async(start = CoroutineStart.UNDISPATCHED) { parts[i % 2].load(LoadPolicy.Remote) }
        }
        start.awaitAll()
        release.complete(Unit)
        loads.awaitAll()
        assertEquals(2, calls.value)
        assertEquals(2, writes.value)
        assertEquals(0, parts[0].value.get())
        assertEquals(1, parts[1].value.get())
    }

    @Test fun concurrentPartitionEditsDeriveFromLastCommittedValue() = bucketScenario {
        val local = LocalSource.memory(0)
        val parts = Partitioned { _: String -> Bucket(local) { update { it, delta: Int -> Available(it + delta) } } }.tested(::Mapped)
        List(32) { async(Dispatchers.Default) { parts["left"].mutate(1) } }.awaitAll()
        assertEquals(32, parts["left"].value.get())
        assertEquals(0, parts["right"].value.get())
    }

    @Test fun cancelledQueuedMutationCannotPassItsPredecessorOrPublishAnEdit() = bucketScenario {
        val release = CompletableDeferred<Unit>()
        val entered = CompletableDeferred<Unit>()
        val operations = mutableListOf<Int>()
        val bucket = Bucket(RemoteSource.snapshot { 0 }, LocalSource.memory(0)) {
            updateValue({ old, delta: Int -> operations += delta; old + delta }) { delta ->
                if (delta == 1) { entered.complete(Unit); release.await() }
                MutationConfirmation.Acknowledged
            }
        }.tested(::Mapped)
        val first = async { bucket.mutate(1) }
        entered.await()
        val second = launch(start = CoroutineStart.UNDISPATCHED) { bucket.mutate(2) }
        second.cancel()
        val third = async(start = CoroutineStart.UNDISPATCHED) { bucket.mutate(3) }
        assertEquals(listOf(1), operations)
        release.complete(Unit)
        first.await()
        second.join()
        third.await()
        assertEquals(listOf(1, 3), operations)
        assertEquals(4, bucket.value.get())
    }

    @Test fun mutationSupersedesPageAndKeepsCursorForRetry() = bucketScenario {
        val started = CompletableDeferred<Unit>()
        val bucket = Bucket(
            remote = RemoteSource.initial(first = { Page(listOf(2), 1) }) { cursor ->
                if (started.complete(Unit)) awaitCancellation()
                Page(listOf(cursor), null)
            },
            mutations = { update { _, value: Int -> Available(listOf(value)) } },
        ).tested(::Mapped)
        bucket.load()
        val pending = async { bucket.loadNext() }
        started.await()
        bucket.mutate(20)
        assertFailsWith<CancellationException> { pending.await() }
        assertTrue(bucket.pagination.hasNextPage)
        bucket.loadNext()
        assertEquals(listOf(20, 1), bucket.value.get())
    }

    @Test fun invalidationCancelsActiveFetchButKeepsItsObservers() = bucketScenario {
        val generation = MutableStateFlow(0)
        val started = CompletableDeferred<Unit>()
        val original = Bucket(
            remote = RemoteSource.snapshot { if (started.complete(Unit)) awaitCancellation(); 3 },
            local = LocalSource.memory(1),
            invalidationKey = generation,
        )
        val bucket = original.tested(::Mapped)
        val updates = async(start = CoroutineStart.UNDISPATCHED) { bucket.updates.take(3).toList() }
        val load = async { bucket.load(LoadPolicy.Remote) }
        started.await()
        generation.value++
        load.await()
        bucket.load()
        assertEquals(listOf(Update(Available(1)), Update(), Update(Available(3))), updates.await())
        original.close()
    }

    @Test fun storeCanPersistAvailableNullAndRejectAnInconsistentClear() = bucketScenario {
        var disk: Availability<String?> = Unavailable
        var inconsistent = true
        val bucket = Bucket(
            remote = RemoteSource.snapshot<String?> { null },
            local = LocalSource.read({ disk }) {
                if (inconsistent && it is LocalWrite.Reset) Available(null) else it.payload.also { disk = it }
            },
        ).tested(::Mapped)
        bucket.load()
        assertNull(disk.get())
        val resetter: Resetting = bucket
        assertFailsWith<InconsistentStoredAvailability> { resetter.reset() }
        assertEquals(Unavailable, bucket.value)
        assertNull(bucket.error)
        bucket.load()
        assertNull(bucket.value.get())
        inconsistent = false
        bucket.reset()
        assertEquals(Unavailable, disk)
    }
}
