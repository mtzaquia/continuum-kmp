package com.mtzaquia.continuum

import com.mtzaquia.continuum.Availability.*
import kotlinx.coroutines.*
import kotlinx.coroutines.flow.*
import kotlin.test.*
import kotlin.time.Duration

class ReconciliationTest {
    @Test fun endpointThatReturnsAfterCancellationStillConfirmsUnlessReset() = scenario {
        for (reset in listOf(false, true)) {
            val started = CompletableDeferred<Unit>()
            val response = CompletableDeferred<Int>()
            val bucket = Bucket(LocalSource.memory(1)) { op: Int ->
                MutationPlan.update({ Available(op) }) {
                    started.complete(Unit)
                    RemoteOutcome.Updated(Available(withContext(NonCancellable) { response.await() }))
                }
            }
            val call = async { bucket.mutate(2) }
            started.await()
            assertEquals(2, bucket.value.get())
            call.cancel()
            if (reset) bucket.reset()
            response.complete(3)
            assertFailsWith<CancellationException> { call.await() }
            assertEquals(if (reset) Unavailable else Available(3), bucket.value)
            assertNull(bucket.error)
        }
    }

    private fun failingRefresh(): RemoteSource<List<Int>, LoadingKind.RemotePaginated> {
        var loads = 0
        return RemoteSource.initial(
            first = { check(++loads == 1) { "refresh" }; Page(listOf(1), 2) },
            next = { Page(listOf(it), null) },
        )
    }

    @Test fun explicitClearIsDistinctFromSkipAndDropsPageAndError() = scenario {
        val bucket = Bucket(
            remote = failingRefresh(),
            mutate = { clear: Boolean -> MutationPlan.remote({ clear }) { _, apply ->
                if (apply) MutationApplication.Update(Unavailable) else MutationApplication.NoChange
            } },
        )
        bucket.load()
        bucket.load(LoadPolicy.Remote)
        assertNotNull(bucket.error)
        val original = bucket.snapshots.value
        bucket.mutate(false)
        assertEquals(original, bucket.snapshots.value)
        assertTrue(bucket.pagination.hasNextPage)
        bucket.mutate(true)
        assertFalse(bucket.pagination.hasNextPage)
        assertTrue(bucket.snapshots.value.idle)
        assertFailsWith<InitialPageNotLoaded> { bucket.loadNext() }
    }

    @Test fun rejectedClearRestoresSnapshotErrorAndAcknowledgedEdit() = scenario {
        val bucket = Bucket(
            remote = failingRefresh(),
            mutate = { clear: Boolean ->
                if (clear) MutationPlan.update({ Unavailable }) { error("rejected") }
                else MutationPlan.update({ Available(it + 7) }) { RemoteOutcome.Acknowledged }
            },
        )
        bucket.load()
        bucket.load(LoadPolicy.Remote)
        val loadError = assertNotNull(bucket.error)
        bucket.mutate(false)
        assertFails { bucket.mutate(true) }
        assertSame(loadError, bucket.error)
        assertTrue(bucket.pagination.hasNextPage)
        assertEquals(listOf(1, 7), bucket.value.get())
    }

    @Test fun confirmationUsesTheCollectionReturnedByTheOptimisticWrite() = scenario {
        data class Item(val id: Int, val label: String)
        fun items(vararg values: Item) = IdentifiedList(values.toList(), Item::id)
        var disk = items(Item(1, "one"), Item(2, "two"))
        val bucket = Bucket(
            local = LocalSource.read({ Available(disk) }) { proposal ->
                val first = proposal.payload.get().first()
                disk = if (first.label == "temporary") items(first) else proposal.payload.get()
                Available(disk)
            },
            mutate = { id: Int -> MutationPlan.updateItem(id, { it.copy(id = 3, label = "temporary") }) {
                assertEquals(listOf(3), disk.ids)
                RemoteOutcome.Updated(Item(4, "confirmed"))
            } },
        )
        bucket.load()
        bucket.mutate(1)
        assertEquals(listOf(4), disk.ids)
        assertSame(disk, bucket.value.get())
        assertEquals("confirmed", bucket[4].get().label)
    }

    @Test fun rejectedFollowUpRestoresUnsavedConfirmationUntilNextCommit() = scenario {
        var disk: Availability<Int> = Available(1)
        var reject = false
        val bucket = Bucket(
            local = LocalSource.read({ disk }) { check(!reject); disk = it.payload; it.payload },
            mutate = { op: String -> when (op) {
                "confirm" -> MutationPlan.update({ Available(2) }) {
                    reject = true
                    RemoteOutcome.Updated(Available(3))
                }
                "reject" -> MutationPlan.update({ Available(it + 1) }) { error("denied") }
                else -> MutationPlan.update { Available(it + 1) }
            } },
        )
        bucket.load()
        assertIs<MutationResult.CompletedWithPersistenceFailure>(bucket.mutate("confirm"))
        assertFails { bucket.reset() }
        reject = false
        assertFails { bucket.mutate("reject") }
        bucket.load(LoadPolicy.Local)
        assertEquals(Available(2), disk)
        assertEquals(3, bucket.value.get())
        bucket.mutate("increment")
        assertEquals(4, disk.get())
        disk = Available(5)
        bucket.load(LoadPolicy.Local)
        assertEquals(5, bucket.value.get())
    }

    @Test fun failedConfirmationRemainsVisibleUntilRefreshCommits() = scenario {
        for (policy in listOf(LoadPolicy.Automatic, LoadPolicy.Remote)) {
            var disk: Availability<Int> = Available(1)
            val writing = CompletableDeferred<Unit>()
            val release = CompletableDeferred<Unit>()
            val bucket = Bucket(
                remote = RemoteSource.snapshot(Duration.ZERO) { 3 },
                local = LocalSource.read({ disk }) {
                    check(it.payload.get() != 2)
                    writing.complete(Unit)
                    release.await()
                    disk = it.payload
                    it.payload
                },
                mutate = { op: Int -> MutationPlan.remote({ op }) { _, n -> MutationApplication.Update(Available(n)) } },
            )
            bucket.load(LoadPolicy.Local)
            assertIs<MutationResult.CompletedWithPersistenceFailure>(bucket.mutate(2))
            val refresh = async { bucket.load(policy) }
            writing.await()
            assertEquals(2, bucket.value.get())
            assertEquals(1, disk.get())
            release.complete(Unit)
            refresh.await()
            assertEquals(3, bucket.value.get())
            assertEquals(3, disk.get())
        }
    }

    @Test fun failedResetWaitsForCanonicalResultOfConfirmedWrite() = scenario {
        val writing = CompletableDeferred<Unit>()
        val release = CompletableDeferred<Unit>()
        var disk = 0
        val bucket = Bucket(
            local = LocalSource.read({ Available(disk) }) {
                check(it.payload.isAvailable)
                writing.complete(Unit)
                release.await()
                disk = it.payload.get().coerceAtMost(1)
                Available(disk)
            },
            mutate = { op: Int -> MutationPlan.remote({ op }) { _, n -> MutationApplication.Update(Available(n)) } },
        )
        bucket.load()
        val edit = async { bucket.mutate(5) }
        writing.await()
        val reset = async(start = CoroutineStart.UNDISPATCHED) { runCatching { bucket.reset() } }
        assertEquals(5, bucket.value.get())
        release.complete(Unit)
        edit.await()
        assertTrue(reset.await().isFailure)
        assertEquals(1, disk)
        assertEquals(1, bucket.value.get())
    }

    @Test fun nonEditingPlansLeaveInflightLoadAlone() = scenario {
        val started = CompletableDeferred<Unit>()
        val reply = CompletableDeferred<Int>()
        val bucket = Bucket(
            remote = RemoteSource.snapshot { started.complete(Unit); reply.await() },
            mutate = { op: Int -> when (op) {
                0 -> MutationPlan.noChange()
                1 -> MutationPlan.remote { }
                2 -> MutationPlan.remote({ 0 }) { _, _ -> MutationApplication.NoChange }
                else -> MutationPlan.update { Available(it + 1) }
            } },
        )
        val load = async { bucket.load() }
        started.await()
        for (op in 0..3) {
            bucket.mutate(op)
            assertTrue(bucket.isLoading)
        }
        reply.complete(9)
        load.await()
        assertEquals(9, bucket.value.get())
    }

    @Test fun remoteFirstEditOnlySupersedesOnApplication() = scenario {
        for (loadFirst in listOf(false, true)) {
            val loading = CompletableDeferred<Unit>()
            val refreshing = CompletableDeferred<Int>()
            val endpoint = CompletableDeferred<Int>()
            val bucket = Bucket(
                local = LocalSource.memory(1),
                remote = RemoteSource.snapshot { loading.complete(Unit); refreshing.await() },
                mutate = { _: Unit -> MutationPlan.remote({ endpoint.await() }) { old, delta ->
                    MutationApplication.Update(Available(old + delta))
                } },
            )
            val load = async { bucket.load(LoadPolicy.Remote) }
            loading.await()
            val edit = async(start = CoroutineStart.UNDISPATCHED) { bucket.mutate(Unit) }
            assertTrue(bucket.isLoading)
            if (loadFirst) { refreshing.complete(2); load.await() }
            endpoint.complete(10)
            edit.await()
            if (!loadFirst) load.await()
            assertEquals(if (loadFirst) 12 else 11, bucket.value.get())
            assertNull(bucket.error)
        }
    }

    @Test fun editsAndResetFenceLateResponsesAcrossAnotherCompletedRefresh() = scenario {
        for (reset in listOf(false, true)) {
            val started = CompletableDeferred<Unit>()
            val reply = CompletableDeferred<Int>()
            val bucket = Bucket(
                local = LocalSource.memory(9),
                remote = RemoteSource.snapshot {
                    if (started.complete(Unit)) withContext(NonCancellable) { reply.await() } else 2
                },
                mutate = { n: Int -> MutationPlan.update { Available(n) } },
            )
            val old = async { bucket.load(LoadPolicy.Remote) }
            started.await()
            try {
                if (reset) bucket.reset() else bucket.mutate(12)
                bucket.load(LoadPolicy.Remote)
            } finally { reply.complete(1) }
            old.await()
            assertEquals(Update(Available(2)), bucket.snapshots.value)
        }
    }

    @Test fun waitingLoadsObserveOnlyTheSettledMutation() = scenario {
        for (policy in listOf(LoadPolicy.Remote, LoadPolicy.Automatic, LoadPolicy.Local)) {
            val response = CompletableDeferred<Int>()
            var calls = 0
            val bucket = Bucket(
                local = LocalSource.memory(1),
                remote = RemoteSource.snapshot(Duration.ZERO) { calls++; 5 },
                mutate = { op: Int -> MutationPlan.update({ Available(op) }) {
                    RemoteOutcome.Updated(Available(response.await()))
                } },
            )
            val edit = async(start = CoroutineStart.UNDISPATCHED) { bucket.mutate(2) }
            val wait = async(start = CoroutineStart.UNDISPATCHED) { bucket.load(policy) }
            assertFalse(wait.isCompleted)
            assertEquals(0, calls)
            response.complete(3)
            edit.await()
            wait.await()
            assertEquals(if (policy == LoadPolicy.Local) 3 else 5, bucket.value.get())
        }
    }
}
