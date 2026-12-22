package com.mtzaquia.continuum

import com.mtzaquia.continuum.Availability.*
import kotlinx.coroutines.*
import kotlin.test.*

class OrderingTest {
    @Test fun failedResetDuringEditUndoesOnlyTheUnconfirmedStoredValue() = bucketScenario {
        var disk: Availability<Int> = Available(9)
        val entered = CompletableDeferred<Unit>()
        val release = CompletableDeferred<Unit>()
        val bucket = Bucket(
            local = LocalSource.read({ disk }) { change ->
                check(change.payload.isAvailable) { "cannot clear" }
                disk = change.payload
                disk
            },
            remote = RemoteSource.snapshot { 1 },
            mutations = { updateValue<Int, Unit>({ _, value -> value }) {
                entered.complete(Unit)
                release.await()
                error("rejected")
            } },
        ).tested(::Mapped)
        bucket.load()
        disk = Available(8)
        val edit = async { runCatching { bucket.mutate(12) } }
        entered.await()
        assertEquals(12, disk.get())
        assertFailsWith<IllegalStateException> { bucket.reset() }
        assertTrue(bucket.snapshots.value.idle)
        assertEquals(8, disk.get())
        release.complete(Unit)
        assertEquals("rejected", edit.await().exceptionOrNull()?.message)
        assertTrue(bucket.snapshots.value.idle)
    }

    @Test fun cancelledResetDoesNotUndoCommittedStorageOrRestoreCursor() = bucketScenario {
        var disk: Availability<List<Int>> = Unavailable
        val clearing = CompletableDeferred<Unit>()
        val release = CompletableDeferred<Unit>()
        val writes = mutableListOf<Availability<List<Int>>>()
        val bucket = Bucket(
            remote = RemoteSource.initial(first = { Page(listOf(1), 2) }, next = { Page(listOf(it), null) }),
            local = PaginatedLocalSource.read({ disk }) { change ->
                if (change is PaginatedLocalWrite.Reset) {
                    clearing.complete(Unit)
                    withContext(NonCancellable) { release.await() }
                }
                disk = if (change is PaginatedLocalWrite.NextPage) Available(disk.get() + change.value) else change.payload
                writes += disk
                disk
            },
        ).tested(::Mapped)
        bucket.load()
        val reset = launch { bucket.reset() }
        clearing.await()
        reset.cancel()
        release.complete(Unit)
        reset.join()
        assertTrue(reset.isCancelled)
        assertTrue(bucket.snapshots.value.idle)
        assertEquals(Unavailable, disk)
        assertEquals(listOf<Availability<List<Int>>>(Available(listOf(1)), Unavailable), writes)
        assertFalse(bucket.pagination.hasNextPage)
        assertFailsWith<InitialPageNotLoaded> { bucket.loadNext() }
    }

    @Test fun automaticMissJoinsAnAlreadyFailedForcedRefresh() = bucketScenario {
        val reading = CompletableDeferred<Unit>()
        val release = CompletableDeferred<Unit>()
        var calls = 0
        val bucket = Bucket(
            local = LocalSource.read({ reading.complete(Unit); release.await(); Unavailable }) { it.payload },
            remote = RemoteSource.snapshot<Int> { calls++; error("offline") },
        ).tested(::Mapped)
        val auto = async { bucket.load() }
        reading.await()
        bucket.load(LoadPolicy.Remote)
        val error = assertNotNull(bucket.error)
        release.complete(Unit)
        auto.await()
        assertSame(error, bucket.error)
        assertEquals(1, calls)
    }

    @Test fun optimisticEditUsesTheResultOfAnAlreadyReservedWrite() = bucketScenario {
        val writing = CompletableDeferred<Unit>()
        val release = CompletableDeferred<Unit>()
        val bucket = Bucket(
            remote = RemoteSource.snapshot { 5 },
            local = LocalSource.read({ Unavailable }) { writing.complete(Unit); release.await(); it.payload },
            mutations = { updateValue { old, delta: Int -> old + delta } },
        ).tested(::Mapped)
        val load = async { bucket.load() }
        writing.await()
        val mutation = async(start = CoroutineStart.UNDISPATCHED) { bucket.mutate(2) }
        assertFalse(mutation.isCompleted)
        release.complete(Unit)
        load.await()
        mutation.await()
        assertEquals(7, bucket.value.get())
    }

    @Test fun sharedRefreshSurvivesCallerCancellation() = bucketScenario {
        val entered = CompletableDeferred<Unit>()
        val reply = CompletableDeferred<Int>()
        var calls = 0
        val bucket = Bucket(remote = RemoteSource.snapshot { calls++; entered.complete(Unit); reply.await() }).tested(::Mapped)
        val first = launch { bucket.load() }
        entered.await()
        val second = async(start = CoroutineStart.UNDISPATCHED) { bucket.load(LoadPolicy.Remote) }
        try {
            first.cancelAndJoin()
            assertTrue(bucket.isLoading)
            assertFalse(second.isCompleted)
        } finally { reply.complete(4) }
        assertTrue(first.isCancelled)
        second.await()
        assertEquals(1, calls)
        assertFalse(bucket.isLoading)
        assertEquals(4, bucket.value.get())
    }

    @Test fun onlyAutomaticWaitsForValidationAfterSharedRead() = bucketScenario {
        val entered = CompletableDeferred<Unit>()
        val disk = CompletableDeferred<Int>()
        val remote = CompletableDeferred<Int>()
        var reads = 0
        val bucket = Bucket(
            local = LocalSource.read({ reads++; entered.complete(Unit); Available(disk.await()) }) { it.payload },
            remote = RemoteSource.snapshot(kotlin.time.Duration.ZERO) { remote.await() },
        ).tested(::Mapped)
        val local = async { bucket.load(LoadPolicy.Local) }
        entered.await()
        val automatic = async(start = CoroutineStart.UNDISPATCHED) { bucket.load() }
        disk.complete(1)
        local.await()
        assertFalse(automatic.isCompleted)
        assertEquals(1, bucket.value.get())
        remote.complete(2)
        automatic.await()
        assertEquals(2, bucket.value.get())
        assertEquals(1, reads)
    }

    @Test fun localCanPublishWhileRemoteIsInFlight() = bucketScenario {
        val entered = CompletableDeferred<Unit>()
        val remote = CompletableDeferred<Int>()
        val bucket = Bucket(
            local = LocalSource.read({ Available(1) }) { it.payload },
            remote = RemoteSource.snapshot { entered.complete(Unit); remote.await() },
        ).tested(::Mapped)
        val load = async { bucket.load(LoadPolicy.Remote) }
        entered.await()
        bucket.load(LoadPolicy.Local)
        assertEquals(1, bucket.value.get())
        assertTrue(bucket.isLoading)
        remote.complete(4)
        load.await()
        assertEquals(4, bucket.value.get())
    }

    @Test fun forcedRefreshDuringCommitWaitsAndUsesItsOwnResult() = bucketScenario {
        val writing = CompletableDeferred<Unit>()
        val release = CompletableDeferred<Unit>()
        var requests = 0
        val bucket = Bucket(
            local = LocalSource.read({ Unavailable }) { writing.complete(Unit); release.await(); it.payload },
            remote = RemoteSource.snapshot { ++requests },
        ).tested(::Mapped)
        val first = async { bucket.load() }
        writing.await()
        val second = async(start = CoroutineStart.UNDISPATCHED) { bucket.load(LoadPolicy.Remote) }
        assertEquals(1, requests)
        release.complete(Unit)
        first.await()
        second.await()
        assertEquals(2, bucket.value.get())
    }

    @Test fun pageJoinsThroughCommitAndRefreshSupersedesFetchingPage() = bucketScenario {
        val writing = CompletableDeferred<Unit>()
        val release = CompletableDeferred<Unit>()
        val next = CompletableDeferred<Unit>()
        var calls = 0
        val bucket = Bucket(
            remote = RemoteSource.initial(first = { Page(listOf(1), 2) }, next = {
                if (++calls == 2) { next.complete(Unit); awaitCancellation() }
                Page(listOf(it), it + 1)
            }),
            local = PaginatedLocalSource.read({ Unavailable }) {
                if (it is PaginatedLocalWrite.NextPage) { writing.complete(Unit); release.await() }
                it.payload
            },
        ).tested(::Mapped)
        bucket.load()
        val page = async { bucket.loadNext() }
        writing.await()
        val joined = async(start = CoroutineStart.UNDISPATCHED) { bucket.loadNext() }
        assertTrue(bucket.pagination.isLoadingNextPage)
        assertFalse(bucket.isLoading)
        release.complete(Unit)
        page.await()
        joined.await()
        assertEquals(1, calls)
        val late = async { bucket.loadNext() }
        next.await()
        bucket.load(LoadPolicy.Remote)
        assertFailsWith<CancellationException> { late.await() }
        assertEquals(listOf(1), bucket.value.get())
        assertNull(bucket.error)
    }

    @Test fun resetRevokesQueuedAndLateEdits() = bucketScenario {
        val started = CompletableDeferred<Unit>()
        val reply = CompletableDeferred<Unit>()
        val planned = mutableListOf<Int>()
        val bucket = Bucket(RemoteSource.snapshot { 0 }, LocalSource.memory(0)) {
            updateValue({ _, op: Int -> planned += op; op }) {
                started.complete(Unit)
                reply.await()
                MutationConfirmation.updated(10)
            }
        }.tested(::Mapped)
        val first = async { bucket.mutate(1) }
        started.await()
        val second = async(start = CoroutineStart.UNDISPATCHED) { bucket.mutate(2) }
        val waiting = async(start = CoroutineStart.UNDISPATCHED) { bucket.load() }
        bucket.reset()
        try {
            waiting.await()
        } finally {
            reply.complete(Unit)
        }
        assertEquals(10, first.await())
        assertFailsWith<CancellationException> { second.await() }
        assertEquals(listOf(1), planned)
        assertFalse(bucket.isLoaded)
    }

    @Test fun overlappingResetsDuringAReservedWriteKeepMemoryClear() = bucketScenario {
        val writing = CompletableDeferred<Unit>()
        val release = CompletableDeferred<Unit>()
        val writes = mutableListOf<LocalWrite<Int>>()
        val bucket = Bucket(
            remote = RemoteSource.snapshot { 1 },
            local = LocalSource.read({ Available(9) }) { request ->
                writes += request
                check(request != LocalWrite.Reset)
                writing.complete(Unit)
                release.await()
                request.payload
            },
        ).tested(::Mapped)
        bucket.load()
        val load = async { bucket.load(LoadPolicy.Remote) }
        writing.await()
        val first = async(start = CoroutineStart.UNDISPATCHED) { bucket.reset() }
        val waiting = async(start = CoroutineStart.UNDISPATCHED) { bucket.load() }
        val second = async(start = CoroutineStart.UNDISPATCHED) { runCatching { bucket.reset() } }
        try {
            load.await()
            waiting.await()
            assertTrue(bucket.snapshots.value.idle)
            assertFalse(bucket.isLoading)
        } finally {
            release.complete(Unit)
        }
        assertFailsWith<CancellationException> { first.await() }
        assertIs<IllegalStateException>(second.await().exceptionOrNull())
        assertTrue(bucket.snapshots.value.idle)
        assertEquals(listOf<LocalWrite<Int>>(LocalWrite.Replace(Available(1)), LocalWrite.Reset), writes)
    }
}
