package com.mtzaquia.continuum

import com.mtzaquia.continuum.Availability.*
import kotlinx.coroutines.*
import kotlinx.coroutines.flow.*
import kotlin.test.*
import kotlin.time.Duration.Companion.minutes

class StaleMarkTest {
    @Test fun markingIsSilentAndCompositionOnlyRefreshesTheMarkedPartition() = bucketScenario {
        var calls = 0
        val source = RemoteSource.snapshot { check(++calls != 3); calls }
        val feeds = Partitioned { _: Int -> Bucket(source) }.tested(::Mapped)
        val first = feeds[1]
        val second = feeds[2]
        first.load()
        second.load()
        first.load(LoadPolicy.Remote)
        val failure = assertNotNull(first.error)
        Composition(first, second) { a, b -> listOf(a, b) }.use { both ->
            val events = mutableListOf<Update<Int>>()
            val observer = launch(Dispatchers.Unconfined) { first.updates.collect { events += it } }
            first.markStale()
            first.markStale()
            observer.cancelAndJoin()
            assertEquals(listOf(Update(Available(1), failure)), events)
            assertSame(failure, first.error)
            assertFalse(first.isLoading)
            assertEquals(3, calls)
            both.load()
            assertEquals(listOf(4, 2), both.value.get())
            assertNull(first.error)
            both.load()
            assertEquals(4, calls)
        }
    }

    @Test fun cacheHitsAndLocalReadsLeaveTheMarkIntact() = bucketScenario {
        var disk = 9
        var calls = 0
        val bucket = Bucket(
            remote = RemoteSource.snapshot { ++calls },
            local = LocalSource.read({ Available(disk) }) { disk = it.payload.get(); it.payload },
        ).tested(::Mapped)
        bucket.markStale()
        bucket.load()
        assertEquals(1, bucket.value.get())
        bucket.markStale()
        disk = 7
        bucket.load(LoadPolicy.Local)
        assertEquals(7, bucket.value.get())
        bucket.load()
        assertEquals(2, bucket.value.get())
        bucket.load()
        assertEquals(2, calls)
    }

    @Test fun pageKeepsMarkUntilFirstPageSucceeds() = bucketScenario {
        var calls = 0
        val bucket = Bucket(RemoteSource.initial(
            staleAfter = 10.minutes,
            first = { Page(listOf(++calls), 7) },
            next = { Page(listOf(it), null) },
        )).tested(::Mapped)
        bucket.load()
        bucket.markStale()
        assertTrue(bucket.pagination.hasNextPage)
        bucket.loadNext()
        assertEquals(listOf(1, 7), bucket.value.get())
        bucket.load()
        assertEquals(listOf(2), bucket.value.get())
        assertTrue(bucket.pagination.hasNextPage)
        bucket.load()
        assertEquals(2, calls)
    }

    @Test fun resetOnlyClearsTheOriginalMarkOnSuccess() = bucketScenario {
        for (fail in listOf(false, true)) for (remark in listOf(false, true)) {
            val started = CompletableDeferred<Unit>()
            val finish = CompletableDeferred<Unit>()
            var calls = 0
            val bucket = Bucket(
                remote = RemoteSource.snapshot { ++calls },
                local = LocalSource.read({ Available(9) }) {
                    if (it == LocalWrite.Reset) {
                        started.complete(Unit)
                        finish.await()
                        check(!fail)
                    }
                    it.payload
                },
            ).tested(::Mapped)
            bucket.load()
            bucket.markStale()
            val reset = async { runCatching { bucket.reset() } }
            started.await()
            if (remark) bucket.markStale()
            finish.complete(Unit)
            assertEquals(fail, reset.await().isFailure)
            bucket.load()
            assertEquals(if (fail || remark) 1 else 9, bucket.value.get())
            assertEquals(if (fail || remark) 1 else 0, calls)
        }
    }

    @Test fun postMarkLoadersWaitForOlderFetchThenShareANewOne() = bucketScenario {
        for (policy in listOf(LoadPolicy.Automatic, LoadPolicy.Remote)) {
            val started = List(2) { CompletableDeferred<Unit>() }
            val replies = List(2) { CompletableDeferred<Int>() }
            var calls = 0
            val bucket = Bucket(RemoteSource.snapshot {
                val index = calls++
                started[index].complete(Unit)
                replies[index].await()
            }).tested(::Mapped)
            bucket.markStale()
            val old = async { bucket.load() }
            started[0].await()
            bucket.markStale()
            val callers = List(3) { async(start = CoroutineStart.UNDISPATCHED) { bucket.load(policy) } }
            assertEquals(1, calls)
            replies[0].complete(1)
            old.await()
            started[1].await()
            yield()
            assertEquals(1, bucket.value.get())
            assertTrue(callers.none { it.isCompleted })
            replies[1].complete(2)
            callers.awaitAll()
            bucket.load()
            assertEquals(2, bucket.value.get())
            assertEquals(2, calls)
        }
    }

    @Test fun markDuringWriteSurvivesCommit() = bucketScenario {
        val started = CompletableDeferred<Unit>()
        val finish = CompletableDeferred<Unit>()
        val writes = mutableListOf<Int>()
        var calls = 0
        val bucket = Bucket(
            remote = RemoteSource.snapshot { ++calls },
            local = LocalSource.read({ Unavailable }) {
                started.complete(Unit)
                finish.await()
                writes += it.payload.get()
                it.payload
            },
        ).tested(::Mapped)
        val old = async { bucket.load() }
        started.await()
        bucket.markStale()
        finish.complete(Unit)
        old.await()
        assertEquals(1, bucket.value.get())
        bucket.load()
        assertEquals(listOf(1, 2), writes)
    }

    @Test fun cancellingWaiterLeavesValidationForLater() = bucketScenario {
        val started = CompletableDeferred<Unit>()
        val finish = CompletableDeferred<Unit>()
        var calls = 0
        val bucket = Bucket(RemoteSource.snapshot { started.complete(Unit); finish.await(); ++calls }).tested(::Mapped)
        val old = async { bucket.load() }
        started.await()
        bucket.markStale()
        val waiter = launch(start = CoroutineStart.UNDISPATCHED) { bucket.load() }
        waiter.cancelAndJoin()
        finish.complete(Unit)
        old.await()
        assertEquals(1, calls)
        assertFalse(bucket.isLoading)
        bucket.load()
        assertEquals(2, bucket.value.get())
    }

    @Test fun markDuringOptimisticEditSurvivesConfirmationOrRollback() = bucketScenario {
        for (reject in listOf(false, true)) {
            val finish = CompletableDeferred<Unit>()
            val bucket = Bucket(RemoteSource.snapshot { 1 }, LocalSource.memory(9)) {
                updateValue({ _, _: Unit -> 8 }) {
                    finish.await()
                    check(!reject)
                    MutationConfirmation.updated(7)
                }
            }.tested(::Mapped)
            val edit = async(start = CoroutineStart.UNDISPATCHED) { runCatching { bucket.mutations() } }
            assertEquals(8, bucket.value.get())
            bucket.markStale()
            finish.complete(Unit)
            assertEquals(reject, edit.await().isFailure)
            assertEquals(if (reject) 9 else 7, bucket.value.get())
            bucket.load()
            assertEquals(1, bucket.value.get())
        }
    }

    @Test fun failedMutationRefreshRetriesOnlyTheLoad() = bucketScenario {
        for (failWrite in listOf(false, true)) {
            var loads = 0
            var endpoints = 0
            val bucket = Bucket(
                remote = RemoteSource.snapshot { check(++loads != 1 || failWrite); loads },
                local = LocalSource.read({ Available(9) }) {
                    check(!failWrite || it.payload != Available(1))
                    it.payload
                },
            ) { remote { reject: Boolean -> endpoints++; check(!reject); 42 } }.tested(::Mapped)
            bucket.load()
            assertFailsWith<IllegalStateException> { bucket.mutations(true) }
            bucket.load()
            assertEquals(0, loads)
            assertEquals(42, bucket.mutations(false))
            assertNotNull(bucket.error)
            assertEquals(9, bucket.value.get())
            bucket.load()
            assertEquals(Update(Available(2)), bucket.snapshots.value)
            bucket.load()
            assertEquals(2, loads)
            assertEquals(2, endpoints)
        }
    }
}
