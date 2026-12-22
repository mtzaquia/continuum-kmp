package com.mtzaquia.continuum

import com.mtzaquia.continuum.Availability.*
import kotlinx.coroutines.*
import kotlinx.coroutines.flow.*
import kotlin.test.*
import kotlin.time.Duration
import kotlin.time.Duration.Companion.seconds
import kotlin.time.TestTimeSource

class LoadParityTest {
    @Test fun cancelledLocalReadLeavesIdleWithoutRemoteFallback() = bucketScenario {
        var fetches = 0
        val bucket = Bucket(
            local = LocalSource.read<Int>({ throw CancellationException("read") }) { it.payload },
            remote = RemoteSource.snapshot { ++fetches },
        ).tested(::Mapped)
        val updates = mutableListOf<Update<Int>>()
        val watcher = launch(Dispatchers.Unconfined) { bucket.updates.collect { updates += it } }
        bucket.load()
        watcher.cancelAndJoin()
        assertEquals(0, fetches)
        assertTrue(updates.isEmpty())
        assertEquals(Update<Int>(), bucket.snapshots.value)
        assertFalse(bucket.isLoading)
    }

    @Test fun cancelledFetchOrWriteLeavesValueAndPreviousErrorUntouched() = bucketScenario {
        for (duringWrite in listOf(false, true)) for (priorFailure in listOf(false, true)) {
            val problem = IllegalStateException("refresh")
            var requests = 0
            var writes = 0
            val bucket = Bucket(
                local = LocalSource.read({ Available(1) }) { writes++; throw CancellationException("write") },
                remote = RemoteSource.snapshot {
                    if (++requests == 1 && priorFailure) throw problem
                    if (!duringWrite) throw CancellationException("fetch")
                    2
                },
            ).tested(::Mapped)
            bucket.load(LoadPolicy.Local)
            if (priorFailure) bucket.load(LoadPolicy.Remote)
            val before = Update(Available(1), if (priorFailure) problem else null)
            val updates = mutableListOf<Update<Int>>()
            val watcher = launch(Dispatchers.Unconfined) { bucket.updates.collect { updates += it } }
            Composition(Input(bucket)) { it * 2 }.use { derived ->
                val mapped = derived.error
                derived.load(CompositionLoadPolicy.RemoteWhenAvailable)
                assertSame(mapped, derived.error)
                assertEquals(2, derived.value.get())
            }
            watcher.cancelAndJoin()
            assertEquals(listOf(before), updates)
            assertEquals(before, bucket.snapshots.value)
            assertFalse(bucket.isLoading)
            assertEquals(if (priorFailure) 2 else 1, requests)
            assertEquals(if (duringWrite) 1 else 0, writes)
        }
    }

    @Test fun cancelledValidationLeavesTheCacheHitAvailableForRetry() = bucketScenario {
        var requests = 0
        val bucket = Bucket(
            local = LocalSource.read({ Available(1) }) { it.payload },
            remote = RemoteSource.snapshot(Duration.ZERO) {
                if (++requests == 1) currentCoroutineContext().cancel()
                2
            },
        ).tested(::Mapped)
        bucket.load()
        assertEquals(Update(Available(1)), bucket.snapshots.value)
        bucket.load()
        assertEquals(Update(Available(2)), bucket.snapshots.value)
    }

    @Test fun cancelledCallerReturnsBeforeSharedSnapshotWorkSettles() = bucketScenario {
        for (policy in listOf(LoadPolicy.Local, LoadPolicy.Remote, LoadPolicy.Automatic)) {
            val entered = CompletableDeferred<Unit>()
            val release = CompletableDeferred<Int>()
            suspend fun waitForValue(): Int {
                entered.complete(Unit)
                return release.await()
            }
            val bucket = Bucket(
                local = LocalSource.read({ Available(waitForValue()) }) { it.payload },
                remote = RemoteSource.snapshot(Duration.ZERO) {
                    if (policy == LoadPolicy.Remote) waitForValue() else 8
                },
            ).tested(::Mapped)
            var returned = false
            val caller = launch {
                bucket.load(policy)
                returned = true
            }
            entered.await()
            try {
                caller.cancelAndJoin()
                assertTrue(returned)
                assertTrue(caller.isCancelled)
                assertTrue(bucket.isLoading)
                assertFalse(bucket.isLoaded)
            } finally { release.complete(7) }
            bucket.loading.first { !it }
            assertEquals(if (policy == LoadPolicy.Automatic) 8 else 7, bucket.value.get())
            assertFalse(bucket.isLoading)
            assertNull(bucket.error)
        }
    }

    @Test fun onlyRemainingPageWaiterReceivesSharedQueryFailure() = bucketScenario {
        val started = CompletableDeferred<Unit>()
        val release = CompletableDeferred<Unit>()
        var calls = 0
        val error = IllegalStateException("query")
        val bucket = Bucket(local = LocalPageSource.initial(first = { Page(listOf(1), 2) }) {
            if (++calls == 1) {
                started.complete(Unit)
                release.await()
                throw error
            }
            Page(listOf(it), null)
        }).tested(::Mapped)
        bucket.load()
        val first = async { runCatching { bucket.loadNext() } }
        started.await()
        var caught: Throwable? = null
        val second = launch(start = CoroutineStart.UNDISPATCHED) {
            caught = runCatching { bucket.loadNext() }.exceptionOrNull()
        }
        try {
            second.cancelAndJoin()
            assertIs<CancellationException>(caught)
            assertTrue(bucket.pagination.isLoadingNextPage)
            assertFalse(first.isCompleted)
        } finally { release.complete(Unit) }
        assertSame(error, first.await().exceptionOrNull())
        assertNull(bucket.error)
        assertTrue(bucket.pagination.hasNextPage)
        bucket.loadNext()
        assertEquals(2, calls)
        assertEquals(listOf(1, 2), bucket.value.get())
    }

    @Test fun cancelledPageWaitingForFirstLoadNeverFetchesNextPage() = bucketScenario {
        val started = CompletableDeferred<Unit>()
        val release = CompletableDeferred<Unit>()
        var pages = 0
        val bucket = Bucket(remote = RemoteSource.initial(
            first = { started.complete(Unit); release.await(); Page(listOf(1), 2) },
            next = { pages++; Page(listOf(it), null) },
        )).tested(::Mapped)
        val first = async { bucket.load() }
        started.await()
        val page = launch(start = CoroutineStart.UNDISPATCHED) { bucket.loadNext() }
        try {
            page.cancelAndJoin()
            assertTrue(bucket.isLoading)
        } finally { release.complete(Unit) }
        first.await()
        assertEquals(0, pages)
        assertTrue(bucket.pagination.hasNextPage)
    }

    @Test fun cancellingActiveCommitWaitAndQueuedRefreshKeepsTheOriginalWrite() = bucketScenario {
        val writing = CompletableDeferred<Unit>()
        val release = CompletableDeferred<Unit>()
        var requests = 0
        val bucket = Bucket(
            local = LocalSource.read({ Unavailable }) { writing.complete(Unit); release.await(); it.payload },
            remote = RemoteSource.snapshot { ++requests },
        ).tested(::Mapped)
        val first = launch { bucket.load(LoadPolicy.Remote) }
        writing.await()
        val queued = launch(start = CoroutineStart.UNDISPATCHED) { bucket.load(LoadPolicy.Remote) }
        try {
            first.cancelAndJoin()
            queued.cancelAndJoin()
            assertTrue(bucket.isLoading)
            assertFalse(bucket.isLoaded)
        } finally { release.complete(Unit) }
        bucket.loading.first { !it }
        assertEquals(1, requests)
        assertEquals(1, bucket.value.get())
    }

    @Test fun cancelledLoadsQueuedBehindMutationNeverStart() = bucketScenario {
        val editing = CompletableDeferred<Unit>()
        val release = CompletableDeferred<Unit>()
        var loads = 0
        var pages = 0
        val remote = RemoteSource.initial(first = { Page(listOf(++loads), 2) }) {
            pages++
            Page(listOf(it), null)
        }
        val bucket = Bucket(remote) {
            updateValue({ items, _: Unit -> items + 3 }) {
                editing.complete(Unit)
                release.await()
                MutationConfirmation.Acknowledged
            }
        }.tested(::Mapped)
        bucket.load()
        val mutation = async { bucket.mutate(Unit) }
        editing.await()
        val refresh = launch(start = CoroutineStart.UNDISPATCHED) { bucket.load(LoadPolicy.Remote) }
        val page = launch(start = CoroutineStart.UNDISPATCHED) { bucket.loadNext() }
        try {
            refresh.cancelAndJoin()
            page.cancelAndJoin()
            assertFalse(mutation.isCompleted)
        } finally { release.complete(Unit) }
        mutation.await()
        assertEquals(1, loads)
        assertEquals(0, pages)
        assertEquals(listOf(1, 3), bucket.value.get())
    }

    @Test fun cachedValidationIsOneLoadingIntervalIncludingPublication() = bucketScenario {
        for (miss in listOf(false, true)) {
            val reply = CompletableDeferred<Int>()
            val fetching = CompletableDeferred<Unit>()
            val bucket = Bucket(
                remote = RemoteSource.snapshot(Duration.ZERO) { fetching.complete(Unit); reply.await() },
                local = LocalSource.read({ if (miss) Unavailable else Available(1) }) { it.payload },
            ).tested(::Mapped)
            val progress = mutableListOf<Pair<Boolean, Availability<Int>>>()
            val watcher = launch(Dispatchers.Unconfined) { bucket.loading.collect { progress += it to bucket.value } }
            val loading = async { bucket.load() }
            fetching.await()
            assertEquals(if (miss) Unavailable else Available(1), bucket.value)
            bucket.load(LoadPolicy.Local)
            assertFalse(loading.isCompleted)
            reply.complete(2)
            loading.await()
            watcher.cancelAndJoin()
            assertEquals(listOf(false, true, false), progress.map { it.first })
            assertEquals(Available(2), progress.last().second)
        }
    }

    @Test fun failedValidationKeepsHitAndRetriesRemoteWithoutAnotherRead() = bucketScenario {
        var requests = 0
        var reads = 0
        val bucket = Bucket(
            remote = RemoteSource.snapshot(Duration.ZERO) { check(++requests != 1); requests },
            local = LocalSource.read({ reads++; Available(0) }) { it.payload },
        ).tested(::Mapped)
        bucket.load()
        assertEquals(0, bucket.value.get())
        assertNotNull(bucket.error)
        bucket.load()
        assertNull(bucket.error)
        bucket.load()
        assertEquals(3, bucket.value.get())
        assertEquals(1, reads)
    }

    @Test fun failedLocalReadPreservesFreshValueAndRetryClearsOnlyLocalError() = bucketScenario {
        var disk: Int? = 1
        val bucket = Bucket(LocalSource.read({ Available(checkNotNull(disk)) }) { it.payload }).tested(::Mapped)
        bucket.load()
        disk = null
        bucket.load(LoadPolicy.Local)
        val error = assertNotNull(bucket.error)
        disk = 2
        bucket.load()
        assertEquals(Update(Available(1), error), bucket.snapshots.value)
        bucket.load(LoadPolicy.Local)
        assertEquals(Update(Available(2)), bucket.snapshots.value)
    }

    @Test fun validationClockStartsAfterCommitAndFailedRefreshDoesNotRenewIt() = bucketScenario {
        val time = TestTimeSource()
        val writing = CompletableDeferred<Unit>()
        val finish = CompletableDeferred<Unit>()
        var calls = 0
        val original = Bucket(
            remote = RemoteSource.snapshot(10.seconds) { check(++calls != 2); calls },
            local = LocalSource.read({ Unavailable }) { writing.complete(Unit); finish.await(); it.payload },
        )
        val bucket = original.tested(::Mapped)
        original.clock = time
        val first = async { bucket.load() }
        writing.await()
        time += 20.seconds
        finish.complete(Unit)
        first.await()
        time += 9.seconds
        bucket.load(LoadPolicy.Remote)
        bucket.load()
        assertEquals(2, calls)
        assertNotNull(bucket.error)
        time += 1.seconds
        bucket.load()
        assertEquals(Update(Available(3)), bucket.snapshots.value)
    }

    @Test fun localHitPreservesCursorAndMissClearsValidation() = bucketScenario {
        var disk: Availability<Int> = Unavailable
        var calls = 0
        val original = Bucket(
            remote = RemoteSource.initial({ Page(++calls, 7) }, staleAfter = 10.seconds) { Page(it) },
            local = PaginatedLocalSource.read({ disk }) { disk = it.payload; disk },
        )
        val bucket = original.tested(::Mapped)
        original.clock = TestTimeSource()
        bucket.load()
        disk = Available(42)
        bucket.load(LoadPolicy.Local)
        bucket.load()
        assertTrue(bucket.pagination.hasNextPage)
        assertEquals(42, bucket.value.get())
        disk = Unavailable
        bucket.load(LoadPolicy.Local)
        assertFalse(bucket.pagination.hasNextPage)
        disk = Available(43)
        bucket.load(LoadPolicy.Local)
        assertFailsWith<InitialPageNotLoaded> { bucket.loadNext() }
        bucket.load()
        assertEquals(2, bucket.value.get())
    }

    @Test fun seededOrFailedLoadsNeverCreateACursor() = bucketScenario {
        for (seed in listOf(Unavailable, Available(emptyList<Int>()))) {
            for (fail in listOf(false, true)) {
                val bucket = Bucket(
                    remote = RemoteSource.initial(
                        first = { check(!fail); Page(listOf(1), 2) },
                        next = { Page(listOf(it), null) },
                    ),
                    local = PaginatedLocalSource.list(seed),
                ).tested(::Mapped)
                if (fail) bucket.load(LoadPolicy.Remote)
                val before = bucket.snapshots.value
                assertFailsWith<InitialPageNotLoaded> { bucket.loadNext() }
                assertEquals(seed, bucket.value)
                assertEquals(before, bucket.snapshots.value)
                assertEquals(fail, bucket.error != null)
            }
        }
    }

    @Test fun pageProtectsBaseFromEarlierReadAndLaterReadSurvivingFailure() = bucketScenario {
        for (readFirst in listOf(false, true)) {
            val reading = CompletableDeferred<Unit>()
            val paging = CompletableDeferred<Unit>()
            val releaseRead = CompletableDeferred<Unit>()
            val releasePage = CompletableDeferred<Unit>()
            var disk = listOf(1)
            val bucket = Bucket(
                remote = RemoteSource.initial(first = { Page(listOf(1), 2) }) {
                    paging.complete(Unit)
                    releasePage.await()
                    check(readFirst)
                    Page(listOf(it), null)
                },
                local = PaginatedLocalSource.read({
                    reading.complete(Unit)
                    releaseRead.await()
                    Available(listOf(9))
                }) { change ->
                    disk = if (change is PaginatedLocalWrite.NextPage) disk + change.value else change.payload.get()
                    Available(disk)
                },
            ).tested(::Mapped)
            bucket.load(LoadPolicy.Remote)
            val read = async(start = CoroutineStart.LAZY) { bucket.load(LoadPolicy.Local) }
            if (readFirst) { read.start(); reading.await() }
            val page = async { runCatching { bucket.loadNext() } }
            paging.await()
            if (!readFirst) { read.start(); reading.await() }
            assertTrue(bucket.isLoading && bucket.pagination.isLoadingNextPage)
            if (!readFirst) {
                releasePage.complete(Unit)
                assertTrue(page.await().isFailure)
            }
            releaseRead.complete(Unit)
            read.await()
            assertEquals(listOf(1), bucket.value.get())
            assertFalse(bucket.isLoading)
            if (readFirst) {
                releasePage.complete(Unit)
                page.await().getOrThrow()
                assertEquals(listOf(1, 2), bucket.value.get())
            } else {
                assertNull(bucket.error)
                assertTrue(bucket.pagination.hasNextPage)
            }
        }
    }

    @Test fun pageWaitsForInitialSnapshotAndSurvivesAllWaitersCancelling() = bucketScenario {
        val starting = CompletableDeferred<Unit>()
        val initial = CompletableDeferred<Unit>()
        val paging = CompletableDeferred<Unit>()
        val release = CompletableDeferred<Unit>()
        var pages = 0
        val bucket = Bucket(remote = RemoteSource.initial(
            first = { starting.complete(Unit); initial.await(); Page(listOf(1), 2) },
            next = { pages++; paging.complete(Unit); release.await(); Page(listOf(it), null) },
        )).tested(::Mapped)
        val first = async { bucket.load() }
        starting.await()
        val readers = List(3) { launch(start = CoroutineStart.UNDISPATCHED) { bucket.loadNext() } }
        initial.complete(Unit)
        first.await()
        paging.await()
        try {
            readers.forEach { it.cancel() }
            readers.joinAll()
            assertTrue(bucket.pagination.isLoadingNextPage)
        } finally { release.complete(Unit) }
        bucket.paginationStates.first { !it.isLoadingNextPage }
        assertEquals(1, pages)
        assertEquals(listOf(1, 2), bucket.value.get())
        assertFalse(bucket.pagination.hasNextPage)
    }

    @Test fun resetFencesSharedLocalAndRemoteSourcesTogether() = bucketScenario {
        val local = CompletableDeferred<Unit>()
        val network = CompletableDeferred<Unit>()
        val release = CompletableDeferred<Unit>()
        val bucket = Bucket(
            remote = RemoteSource.snapshot { network.complete(Unit); withContext(NonCancellable) { release.await() }; 5 },
            local = LocalSource.read({ if (local.complete(Unit)) awaitCancellation(); Available(1) }) { it.payload },
        ).tested(::Mapped)
        val read = async { bucket.load(LoadPolicy.Local) }
        local.await()
        val refresh = async { bucket.load(LoadPolicy.Remote) }
        network.await()
        val joined = async(start = CoroutineStart.UNDISPATCHED) { bucket.load() }
        try {
            bucket.reset()
            for (task in listOf(read, refresh, joined)) task.await()
        } finally {
            release.complete(Unit)
        }
        assertFalse(bucket.isLoading)
        assertTrue(bucket.snapshots.value.idle)
    }

    @Test fun partitionedStoresAndClocksAreIndependentEvenWithSharedSources() = bucketScenario {
        val time = TestTimeSource()
        var calls = 0
        val source = RemoteSource.initial({ Page(listOf(++calls), 7) }, staleAfter = 10.seconds) { Page(listOf(it)) }
        val partitions = Partitioned { _: String -> Bucket(source).apply { clock = time } }.tested(::Mapped)
        val a = partitions["a"]
        val b = partitions["b"]
        a.load()
        time += 5.seconds
        b.load()
        a.loadNext()
        assertEquals(listOf(1, 7), a.value.get())
        assertFalse(a.pagination.hasNextPage)
        assertTrue(b.pagination.hasNextPage)
        time += 5.seconds
        b.load()
        a.load()
        assertEquals(listOf(2), b.value.get())
        assertEquals(listOf(3), a.value.get())
    }
}
