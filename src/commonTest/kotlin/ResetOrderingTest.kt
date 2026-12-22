package com.mtzaquia.continuum

import com.mtzaquia.continuum.Availability.*
import kotlinx.coroutines.*
import kotlinx.coroutines.flow.*
import kotlin.test.*
import kotlin.time.Duration.Companion.hours

class ResetOrderingTest {
    @Test fun keyChangeClearsCommittingPageAndHoldsNewLoadsThroughCleanup() = bucketScenario {
        for (policy in listOf(LoadPolicy.Automatic, LoadPolicy.Local, LoadPolicy.Remote)) {
            val generation = MutableStateFlow(0)
            val writing = CompletableDeferred<Unit>()
            val commit = CompletableDeferred<Unit>()
            val resetting = CompletableDeferred<Unit>()
            val finish = CompletableDeferred<Unit>()
            var disk: Availability<List<Int>> = Unavailable
            val store = PaginatedLocalSource.read({
                check(finish.isCompleted)
                disk
            }) { request ->
                when (request) {
                    is PaginatedLocalWrite.InitialPage -> Available(request.value).also { disk = it }
                    is PaginatedLocalWrite.NextPage -> {
                        writing.complete(Unit)
                        commit.await()
                        Available(disk.get() + request.value).also { disk = it }
                    }
                    PaginatedLocalWrite.Reset -> {
                        assertEquals(listOf(1, 2), disk.get())
                        resetting.complete(Unit)
                        finish.await()
                        disk = Available(listOf(3))
                        Unavailable
                    }
                    is PaginatedLocalWrite.Replace -> error("Unexpected replacement")
                }
            }
            val remote = RemoteSource.initial({
                if (!disk.isAvailable) Page(listOf(1), 2) else {
                    check(finish.isCompleted)
                    Page(listOf(4), null)
                }
            }) { Page(listOf(it), it + 1) }
            Bucket(remote, store, invalidationKey = generation).use { owner ->
                val bucket = owner.tested(::Mapped)
                bucket.load(LoadPolicy.Remote)
                val updates = bucket.updates.take(3).produceIn(this)
                assertEquals(Available(listOf(1)), updates.receive().value)
                val page = async { bucket.loadNext() }
                writing.await()
                val earlier = async(start = CoroutineStart.UNDISPATCHED) { bucket.load(LoadPolicy.Local) }
                generation.value++
                assertTrue(updates.receive().idle)
                assertTrue(bucket.snapshots.value.idle)
                assertFalse(bucket.pagination.hasNextPage)
                assertFalse(bucket.pagination.isLoadingNextPage)
                assertFailsWith<CancellationException> { page.await() }
                earlier.await()

                val later = async(start = CoroutineStart.UNDISPATCHED) { bucket.load(policy) }
                assertFalse(later.isCompleted)
                commit.complete(Unit)
                resetting.await()
                assertFalse(later.isCompleted)
                assertTrue(bucket.snapshots.value.idle)
                finish.complete(Unit)
                later.await()
                val expected = Available(listOf(if (policy == LoadPolicy.Remote) 4 else 3))
                assertEquals(expected, updates.receive().value)
                assertEquals(expected, bucket.value)
            }
        }
    }

    @Test fun keyChangeCancelsAReadBlockingAReservedWrite() = bucketScenario {
        val generation = MutableStateFlow(0)
        val reading = CompletableDeferred<Unit>()
        val resetting = CompletableDeferred<Unit>()
        val finish = CompletableDeferred<Unit>()
        val writes = mutableListOf<LocalWrite<Int>>()
        val local = LocalSource.read<Int>({
            reading.complete(Unit)
            awaitCancellation()
        }) { request ->
            currentCoroutineContext().ensureActive()
            writes += request
            if (request == LocalWrite.Reset) {
                resetting.complete(Unit)
                finish.await()
            }
            request.payload
        }
        Bucket(RemoteSource.snapshot { 2 }, local, invalidationKey = generation).use { owner ->
            val bucket = owner.tested(::Mapped)
            val read = async { bucket.load(LoadPolicy.Local) }
            reading.await()
            val refresh = async { bucket.load(LoadPolicy.Remote) }
            while (!owner.isCommitting()) yield()
            generation.value++
            resetting.await()
            read.await()
            refresh.await()
            assertFalse(bucket.isLoading)
            assertTrue(bucket.snapshots.value.idle)
            assertEquals(listOf<LocalWrite<Int>>(LocalWrite.Replace(Available(2)), LocalWrite.Reset), writes)
            finish.complete(Unit)
            while (owner.isCommitting()) yield()
        }
    }

    @Test fun resetUndoesASuspendedOptimisticWriteEvenWhenCancelledOrSuperseded() = bucketScenario {
        for (outcome in ResetOutcome.entries) {
            val writing = CompletableDeferred<Unit>()
            val commit = CompletableDeferred<Unit>()
            var disk: Availability<Int> = Available(9)
            val writes = mutableListOf<LocalWrite<Int>>()
            val local = LocalSource.read({ disk }) { request ->
                writes += request
                if (request is LocalWrite.Replace) {
                    writing.complete(Unit)
                    commit.await()
                    disk = request.value
                } else assertEquals(Available(9), disk)
                request.payload
            }
            val bucket = Bucket(RemoteSource.snapshot { 0 }, local) {
                updateValue<Unit, Unit>({ _, _ -> 1 }) { error("Revoked endpoint") }
            }.tested(::Mapped)
            bucket.load()
            val edit = async { bucket.mutate() }
            writing.await()
            val reset = async(start = CoroutineStart.UNDISPATCHED) { bucket.reset() }
            val replacement = when (outcome) {
                ResetOutcome.Superseded -> async(start = CoroutineStart.UNDISPATCHED) { bucket.reset() }
                ResetOutcome.Cancelled -> { reset.cancel(); null }
                ResetOutcome.Completed -> null
            }
            try {
                assertTrue(bucket.snapshots.value.idle)
            } finally {
                commit.complete(Unit)
            }
            assertFailsWith<CancellationException> { edit.await() }
            if (outcome == ResetOutcome.Completed) reset.await()
            else assertFailsWith<CancellationException> { reset.await() }
            replacement?.await()
            val expected = mutableListOf<LocalWrite<Int>>(LocalWrite.Replace(Available(1)), LocalWrite.Replace(Available(9)))
            if (outcome != ResetOutcome.Cancelled) expected += LocalWrite.Reset
            assertEquals(expected, writes)
            assertTrue(bucket.snapshots.value.idle)
            bucket.load()
            assertEquals(Available(9), bucket.value)
        }
    }

    @Test fun rejectedResetDropsErrorCursorAndFreshnessUntilReload() = bucketScenario {
        var calls = 0
        val remote = RemoteSource.initial({
            check(++calls != 2) { "offline" }
            Page(listOf(calls), 2)
        }, staleAfter = 1.hours) { Page(listOf(it)) }
        val store = PaginatedLocalSource.read({ Available(listOf(1)) }) {
            check(it != PaginatedLocalWrite.Reset) { "reset failed" }
            it.payload
        }
        val bucket = Bucket(remote, store).tested(::Mapped)
        bucket.load(LoadPolicy.Remote)
        bucket.load(LoadPolicy.Remote)
        assertEquals("offline", bucket.error?.message)
        assertTrue(bucket.pagination.hasNextPage)
        assertFailsWith<IllegalStateException> { bucket.reset() }
        assertTrue(bucket.snapshots.value.idle)
        assertFalse(bucket.pagination.hasNextPage)
        bucket.load(LoadPolicy.Local)
        assertEquals(listOf(1), bucket.value.get())
        assertNull(bucket.error)
        assertFailsWith<InitialPageNotLoaded> { bucket.loadNext() }
        bucket.load()
        assertEquals(listOf(3), bucket.value.get())
    }

    @Test fun resetCancelsTheEditReadBeforeWriting() = bucketScenario {
        val reading = CompletableDeferred<Unit>()
        var reads = 0
        val store = LocalSource.read({
            if (++reads == 1) Available(9) else {
                reading.complete(Unit)
                awaitCancellation()
            }
        }) { change ->
            assertEquals(LocalWrite.Reset, change)
            Unavailable
        }
        val bucket = Bucket(store) { updateValue<Unit> { _, _ -> 1 } }.tested(::Mapped)
        bucket.load()
        val edit = async { bucket.mutate() }
        reading.await()
        bucket.reset()
        assertFailsWith<CancellationException> { edit.await() }
        assertTrue(bucket.snapshots.value.idle)
        assertEquals(2, reads)
    }

    private enum class ResetOutcome { Completed, Cancelled, Superseded }
}
