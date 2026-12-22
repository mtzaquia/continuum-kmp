package com.mtzaquia.continuum

import com.mtzaquia.continuum.Availability.*
import kotlinx.coroutines.*
import kotlinx.coroutines.flow.*
import kotlin.test.*
import kotlin.time.Duration

class ReconciliationTest {
    @Test fun endpointThatReturnsAfterCancellationStillConfirmsUnlessReset() = bucketScenario {
        for (reset in listOf(false, true)) {
            val started = CompletableDeferred<Unit>()
            val response = CompletableDeferred<Int>()
            val bucket = Bucket(RemoteSource.snapshot { 1 }, LocalSource.memory(1)) {
                update({ _, op: Int -> Available(op) }) {
                    started.complete(Unit)
                    MutationConfirmation.updated(Available(withContext(NonCancellable) { response.await() }))
                }
            }.tested(::Mapped)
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

    @Test fun explicitClearIsDistinctFromSkipAndDropsPageAndError() = bucketScenario {
        val bucket = Bucket(
            remote = failingRefresh(),
            mutations = { noChange<Unit>() to update<Unit> { _, _ -> Unavailable } },
        ).tested(::Mapped)
        bucket.load()
        bucket.load(LoadPolicy.Remote)
        assertNotNull(bucket.error)
        val original = bucket.snapshots.value
        bucket.mutation { it.first }()
        assertEquals(original, bucket.snapshots.value)
        assertTrue(bucket.pagination.hasNextPage)
        bucket.mutation { it.second }()
        assertFalse(bucket.pagination.hasNextPage)
        assertTrue(bucket.snapshots.value.idle)
        assertFailsWith<InitialPageNotLoaded> { bucket.loadNext() }
    }

    @Test fun rejectedClearRestoresSnapshotErrorAndAcknowledgedEdit() = bucketScenario {
        val bucket = Bucket(
            remote = failingRefresh(),
            mutations = {
                update({ items, clear: Boolean -> if (clear) Unavailable else Available(items + 7) }) { clear ->
                    check(!clear) { "rejected" }
                    MutationConfirmation.Acknowledged
                }
            },
        ).tested(::Mapped)
        bucket.load()
        bucket.load(LoadPolicy.Remote)
        val loadError = assertNotNull(bucket.error)
        bucket.mutate(false)
        assertFails { bucket.mutate(true) }
        assertSame(loadError, bucket.error)
        assertTrue(bucket.pagination.hasNextPage)
        assertEquals(listOf(1, 7), bucket.value.get())
    }

    @Test fun confirmationUsesTheCollectionReturnedByTheOptimisticWrite() = bucketScenario {
        data class Item(val id: Int, val label: String)
        fun items(vararg values: Item) = IdentifiedList(values.toList(), Item::id)
        var disk = items(Item(1, "one"), Item(2, "two"))
        val bucket = Bucket(
            remote = RemoteSource.snapshot { disk },
            local = LocalSource.read({ Available(disk) }) { proposal ->
                val first = proposal.payload.get().first()
                disk = if (first.label == "temporary") items(first) else proposal.payload.get()
                Available(disk)
            },
            mutations = { updateItem({ id: Int -> id }, { item, _ -> item.copy(id = 3, label = "temporary") }) {
                assertEquals(listOf(3), disk.ids)
                MutationConfirmation.updated(Item(4, "confirmed"))
            } },
        ).tested(::Mapped)
        bucket.load()
        bucket.mutate(1)
        assertEquals(listOf(4), disk.ids)
        assertSame(disk, bucket.value.get())
        assertEquals("confirmed", bucket[4].get().label)
    }

    @Test fun rejectedFollowUpRestoresUnsavedConfirmationUntilNextCommit() = bucketScenario {
        var disk: Availability<Int> = Available(1)
        var reject = false
        val failure = IllegalStateException("store")
        class Edits(scope: RemoteMutationScope<Int>) {
            val confirm = scope.updateValue({ _, _: Unit -> 2 }) {
                reject = true
                MutationConfirmation.updated(3)
            }
            val fail = scope.updateValue<Unit, Unit>({ value, _ -> value + 1 }) { error("denied") }
            val increment = scope.updateValue<Unit> { value, _ -> value + 1 }
        }
        val bucket = Bucket(
            remote = RemoteSource.snapshot { 1 },
            local = LocalSource.read({ disk }) { if (reject) throw failure; disk = it.payload; it.payload },
            mutations = ::Edits,
        ).tested(::Mapped)
        bucket.load()
        val result = bucket.mutation(Edits::confirm)()
        assertEquals(3, result)
        reject = false
        assertFails { bucket.mutation(Edits::fail)() }
        bucket.load(LoadPolicy.Local)
        assertEquals(Available(2), disk)
        assertEquals(3, bucket.value.get())
        bucket.mutation(Edits::increment)()
        assertEquals(4, disk.get())
        disk = Available(5)
        bucket.load(LoadPolicy.Local)
        assertEquals(5, bucket.value.get())

        bucket.mutation(Edits::confirm)()
        assertFails { bucket.reset() }
        assertTrue(bucket.snapshots.value.idle)
        bucket.load(LoadPolicy.Local)
        assertEquals(Available(2), bucket.value)
    }

    @Test fun failedConfirmationRemainsVisibleUntilRefreshCommits() = bucketScenario {
        for (policy in listOf(LoadPolicy.Automatic, LoadPolicy.Remote)) {
            var disk: Availability<Int> = Available(1)
            val writing = CompletableDeferred<Unit>()
            val release = CompletableDeferred<Unit>()
            val bucket = Bucket(
                remote = RemoteSource.snapshot(Duration.ZERO) { 3 },
                local = LocalSource.read({ disk }) {
                    if (it.payload == Available(1)) return@read it.payload
                    check(it.payload.get() != 2)
                    writing.complete(Unit)
                    release.await()
                    disk = it.payload
                    it.payload
                },
                mutations = { updateValue({ old, _: Int -> old }) { MutationConfirmation.updated(it) } },
            ).tested(::Mapped)
            bucket.load(LoadPolicy.Local)
            assertEquals(2, bucket.mutate(2))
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

    @Test fun failedResetIgnoresLateConfirmationUntilTheNextRead() = bucketScenario {
        val writing = CompletableDeferred<Unit>()
        val release = CompletableDeferred<Unit>()
        var disk = 0
        val bucket = Bucket(
            remote = RemoteSource.snapshot { 0 },
            local = LocalSource.read({ Available(disk) }) {
                if (it.payload == Available(0)) return@read it.payload
                check(it.payload.isAvailable)
                writing.complete(Unit)
                release.await()
                disk = it.payload.get().coerceAtMost(1)
                Available(disk)
            },
            mutations = { updateValue({ old, _: Int -> old }) { MutationConfirmation.updated(it) } },
        ).tested(::Mapped)
        bucket.load()
        val edit = async { bucket.mutate(5) }
        writing.await()
        val reset = async(start = CoroutineStart.UNDISPATCHED) { runCatching { bucket.reset() } }
        assertTrue(bucket.snapshots.value.idle)
        release.complete(Unit)
        edit.await()
        assertTrue(reset.await().isFailure)
        assertTrue(bucket.snapshots.value.idle)
        assertEquals(1, disk)
        bucket.load(LoadPolicy.Local)
        assertEquals(1, bucket.value.get())
    }

    @Test fun skippedEditsLeaveInflightLoadAlone() = bucketScenario {
        val started = CompletableDeferred<Unit>()
        val reply = CompletableDeferred<Int>()
        class Edits(scope: RemoteMutationScope<Int>) {
            val skip = scope.noChange<Unit>()
            val local = scope.updateValue<Unit> { value, _ -> value + 1 }
            val remote = scope.updateValue({ _, _: Unit -> error("missing") }) { MutationConfirmation.Acknowledged }
        }
        val bucket = Bucket(
            remote = RemoteSource.snapshot { started.complete(Unit); reply.await() },
            mutations = ::Edits,
        ).tested(::Mapped)
        val load = async { bucket.load() }
        started.await()
        for (select in listOf(Edits::skip, Edits::local, Edits::remote)) {
            bucket.mutation(select)()
            assertTrue(bucket.isLoading)
        }
        reply.complete(9)
        load.await()
        assertEquals(9, bucket.value.get())
    }

    @Test fun remoteSuccessAlwaysStartsAFreshLoad() = bucketScenario {
        for (loadFirst in listOf(false, true)) {
            val loading = CompletableDeferred<Unit>()
            val refreshing = CompletableDeferred<Int>()
            val endpoint = CompletableDeferred<Int>()
            val bucket = Bucket(
                local = LocalSource.memory(1),
                remote = RemoteSource.snapshot { if (loading.complete(Unit)) refreshing.await() else 12 },
                mutations = { remote { _: Unit -> endpoint.await() } },
            ).tested(::Mapped)
            val load = async { bucket.load(LoadPolicy.Remote) }
            loading.await()
            val edit = async(start = CoroutineStart.UNDISPATCHED) { bucket.mutate(Unit) }
            assertTrue(bucket.isLoading)
            if (loadFirst) { refreshing.complete(2); load.await() }
            endpoint.complete(10)
            assertEquals(10, edit.await())
            if (!loadFirst) load.await()
            assertEquals(12, bucket.value.get())
            assertNull(bucket.error)
        }
    }

    @Test fun editsAndResetFenceLateResponsesAcrossAnotherCompletedRefresh() = bucketScenario {
        for (reset in listOf(false, true)) {
            val started = CompletableDeferred<Unit>()
            val reply = CompletableDeferred<Int>()
            val bucket = Bucket(
                local = LocalSource.memory(9),
                remote = RemoteSource.snapshot {
                    if (started.complete(Unit)) withContext(NonCancellable) { reply.await() } else 2
                },
                mutations = { update { _, n: Int -> Available(n) } },
            ).tested(::Mapped)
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

    @Test fun waitingLoadsObserveOnlyTheSettledMutation() = bucketScenario {
        for (policy in listOf(LoadPolicy.Remote, LoadPolicy.Automatic, LoadPolicy.Local)) {
            val response = CompletableDeferred<Int>()
            var calls = 0
            val bucket = Bucket(
                local = LocalSource.memory(1),
                remote = RemoteSource.snapshot(Duration.ZERO) { calls++; 5 },
                mutations = { update({ _, op: Int -> Available(op) }) {
                    MutationConfirmation.updated(Available(response.await()))
                } },
            ).tested(::Mapped)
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
