package com.mtzaquia.continuum

import com.mtzaquia.continuum.Availability.*
import kotlinx.coroutines.*
import kotlin.test.*

class OrderingTest {
    @Test fun failedResetDuringEditRestoresBothOriginals() = scenario {
        var disk: Availability<Int> = Available(9)
        val entered = CompletableDeferred<Unit>()
        val release = CompletableDeferred<Unit>()
        val bucket = Bucket(
            local = LocalSource.read({ disk }) { change ->
                check(change.payload.isAvailable) { "cannot clear" }
                disk = change.payload
                disk
            },
            mutate = { value: Int -> MutationPlan.update({ Available(value) }) {
                entered.complete(Unit)
                release.await()
                error("rejected")
            } },
        )
        bucket.load()
        disk = Available(8)
        val edit = async { runCatching { bucket.mutate(12) } }
        entered.await()
        assertEquals(12, disk.get())
        assertFailsWith<IllegalStateException> { bucket.reset() }
        assertEquals(9, bucket.value.get())
        assertEquals(8, disk.get())
        release.complete(Unit)
        assertEquals("rejected", edit.await().exceptionOrNull()?.message)
        assertEquals(9, bucket.value.get())
    }

    @Test fun cancelledResetRestoresStorageAndCursor() = scenario {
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
        )
        bucket.load()
        val reset = launch { bucket.reset() }
        clearing.await()
        reset.cancel()
        release.complete(Unit)
        reset.join()
        assertTrue(reset.isCancelled)
        assertEquals(listOf(1), bucket.value.get())
        assertEquals(disk, bucket.value)
        assertEquals(listOf<Availability<List<Int>>>(Available(listOf(1)), Unavailable, Available(listOf(1))), writes)
        assertTrue(bucket.pagination.hasNextPage)
        bucket.loadNext()
        assertEquals(listOf(1, 2), bucket.value.get())
    }

    @Test fun automaticMissJoinsAnAlreadyFailedForcedRefresh() = scenario {
        val reading = CompletableDeferred<Unit>()
        val release = CompletableDeferred<Unit>()
        var calls = 0
        val bucket = Bucket(
            local = LocalSource.read({ reading.complete(Unit); release.await(); Unavailable }) { it.payload },
            remote = RemoteSource.snapshot<Int> { calls++; error("offline") },
        )
        val auto = async { bucket.load() }
        reading.await()
        bucket.load(LoadPolicy.Remote)
        val error = assertNotNull(bucket.error)
        release.complete(Unit)
        auto.await()
        assertSame(error, bucket.error)
        assertEquals(1, calls)
    }

    @Test fun remoteFirstEditUsesTheResultOfAnAlreadyReservedWrite() = scenario {
        val writing = CompletableDeferred<Unit>()
        val release = CompletableDeferred<Unit>()
        val bucket = Bucket(
            remote = RemoteSource.snapshot { 5 },
            local = LocalSource.read({ Unavailable }) { writing.complete(Unit); release.await(); it.payload },
            mutate = { delta: Int -> MutationPlan.remote({ delta }) { old, amount ->
                MutationApplication.Update(Available(old + amount))
            } },
        )
        val load = async { bucket.load() }
        writing.await()
        val mutation = async(start = CoroutineStart.UNDISPATCHED) { bucket.mutate(2) }
        assertFalse(mutation.isCompleted)
        release.complete(Unit)
        load.await()
        mutation.await()
        assertEquals(7, bucket.value.get())
    }

    @Test fun sharedRefreshSurvivesCallerCancellation() = scenario {
        val entered = CompletableDeferred<Unit>()
        val reply = CompletableDeferred<Int>()
        var calls = 0
        val bucket = Bucket(remote = RemoteSource.snapshot { calls++; entered.complete(Unit); reply.await() })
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

    @Test fun onlyAutomaticWaitsForValidationAfterSharedRead() = scenario {
        val entered = CompletableDeferred<Unit>()
        val disk = CompletableDeferred<Int>()
        val remote = CompletableDeferred<Int>()
        var reads = 0
        val bucket = Bucket(
            local = LocalSource.read({ reads++; entered.complete(Unit); Available(disk.await()) }) { it.payload },
            remote = RemoteSource.snapshot(kotlin.time.Duration.ZERO) { remote.await() },
        )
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

    @Test fun localCanPublishWhileRemoteIsInFlight() = scenario {
        val entered = CompletableDeferred<Unit>()
        val remote = CompletableDeferred<Int>()
        val bucket = Bucket(
            local = LocalSource.read({ Available(1) }) { it.payload },
            remote = RemoteSource.snapshot { entered.complete(Unit); remote.await() },
        )
        val load = async { bucket.load(LoadPolicy.Remote) }
        entered.await()
        bucket.load(LoadPolicy.Local)
        assertEquals(1, bucket.value.get())
        assertTrue(bucket.isLoading)
        remote.complete(4)
        load.await()
        assertEquals(4, bucket.value.get())
    }

    @Test fun forcedRefreshDuringCommitWaitsAndUsesItsOwnResult() = scenario {
        val writing = CompletableDeferred<Unit>()
        val release = CompletableDeferred<Unit>()
        var requests = 0
        val bucket = Bucket(
            local = LocalSource.read({ Unavailable }) { writing.complete(Unit); release.await(); it.payload },
            remote = RemoteSource.snapshot { ++requests },
        )
        val first = async { bucket.load() }
        writing.await()
        val second = async(start = CoroutineStart.UNDISPATCHED) { bucket.load(LoadPolicy.Remote) }
        assertEquals(1, requests)
        release.complete(Unit)
        first.await()
        second.await()
        assertEquals(2, bucket.value.get())
    }

    @Test fun pageJoinsThroughCommitAndRefreshSupersedesFetchingPage() = scenario {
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
        )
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

    @Test fun resetRevokesQueuedAndLateEdits() = scenario {
        val started = CompletableDeferred<Unit>()
        val reply = CompletableDeferred<Unit>()
        val planned = mutableListOf<Int>()
        val bucket = Bucket(LocalSource.memory(0)) { op: Int ->
            planned += op
            MutationPlan.update({ Available(op) }) {
                started.complete(Unit)
                reply.await()
                RemoteOutcome.Updated(Available(10))
            }
        }
        val first = async { bucket.mutate(1) }
        started.await()
        val second = async(start = CoroutineStart.UNDISPATCHED) { bucket.mutate(2) }
        bucket.reset()
        reply.complete(Unit)
        assertEquals(MutationResult.Completed, first.await())
        assertFailsWith<CancellationException> { second.await() }
        assertEquals(listOf(1), planned)
        assertFalse(bucket.isLoaded)
    }

    @Test fun overlappingResetsInheritErrorSnapshotAndCursor() = scenario {
        val reading = CompletableDeferred<Unit>()
        var reads = 0
        var loads = 0
        val bucket = Bucket(
            remote = RemoteSource.initial(
                first = { check(++loads == 1) { "refresh" }; Page(listOf(1), 2) },
                next = { Page(listOf(it), null) },
            ),
            local = PaginatedLocalSource.read({
                if (++reads == 1) { reading.complete(Unit); awaitCancellation() }
                Available(listOf(1))
            }) { check(it !is PaginatedLocalWrite.Reset); it.payload },
        )
        bucket.load(LoadPolicy.Remote)
        bucket.load(LoadPolicy.Remote)
        val first = async { bucket.reset() }
        reading.await()
        assertFalse(bucket.isLoaded)
        assertFailsWith<IllegalStateException> { bucket.reset() }
        assertFailsWith<CancellationException> { first.await() }
        assertEquals(listOf(1), bucket.value.get())
        assertTrue(bucket.pagination.hasNextPage)
        assertEquals("refresh", bucket.error?.message)
    }
}
