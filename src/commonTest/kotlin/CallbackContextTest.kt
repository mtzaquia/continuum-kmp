package com.mtzaquia.continuum

import com.mtzaquia.continuum.Availability.*
import kotlinx.coroutines.*
import kotlin.coroutines.ContinuationInterceptor
import kotlin.test.*

class CallbackContextTest {
    private suspend fun onWorker() {
        assertSame(Dispatchers.Default, currentCoroutineContext()[ContinuationInterceptor])
        yield()
        assertSame(Dispatchers.Default, currentCoroutineContext()[ContinuationInterceptor])
    }

    @Test fun customStorageRunsOnWorkersForEditsRollbackAndReset() = bucketScenario {
        assertNotSame(Dispatchers.Default, currentCoroutineContext()[ContinuationInterceptor])
        var disk: Availability<Int> = Available(1)
        val writes = mutableListOf<Availability<Int>>()
        val local = LocalSource.read({ onWorker(); disk }) { change ->
            onWorker()
            disk = change.payload
            writes += disk
            disk
        }
        Bucket(RemoteSource.snapshot { 0 }, local) {
            updateValue<Int, Unit>({ _, value -> value }) {
                onWorker()
                error("Rejected")
            }
        }.use { owner ->
            val bucket = owner.tested(::Mapped)
            bucket.load()
            assertEquals(1, bucket.value.get())
            assertFailsWith<IllegalStateException> { bucket.mutate(2) }
            assertEquals(Available(1), disk)
            assertEquals(disk, bucket.value)
            bucket.reset()
            assertEquals(listOf(Available(2), Available(1), Unavailable), writes)
        }
    }

    @Test fun endpointsAndSnapshotRefreshRunOnWorkers() = bucketScenario {
        class Edits(scope: RemoteMutationScope<IdentifiedList<Int, Int>>) {
            val submit = scope.remote { n: Int -> onWorker(); n }
            val replace = scope.update({ _, n: Int -> Available(IdentifiedList(listOf(n)) { it }) }) {
                onWorker()
                MutationConfirmation.Acknowledged
            }
            val change = scope.updateItem({ id: Int -> id }, { item, _ -> item }) {
                onWorker()
                MutationConfirmation.updated(it + 1)
            }
        }
        val remote = RemoteSource.snapshot { onWorker(); IdentifiedList(listOf(1)) { it } }
        Bucket(remote, mutations = ::Edits).use { owner ->
            val bucket = owner.tested(::Mapped)
            assertEquals(7, bucket.mutation(Edits::submit)(7))
            assertEquals(listOf(1), bucket.value.get().ids)
            bucket.mutation(Edits::replace)(2)
            assertEquals(listOf(2), bucket.value.get().ids)
            assertEquals(3, bucket.mutation(Edits::change)(2))
            assertEquals(listOf(3), bucket.value.get().ids)
        }
    }

    @Test fun localAndRemotePagesAndPageStorageRunOnWorkers() = bucketScenario {
        suspend fun first(): Page<List<Int>, Int> { onWorker(); return Page(listOf(1), 2) }
        suspend fun next(cursor: Int): Page<List<Int>, Int> { onWorker(); return Page(listOf(cursor)) }
        val store = PaginatedLocalSource.read<List<Int>>({ onWorker(); Unavailable }) { request ->
            onWorker()
            request.payload
        }
        Bucket(LocalPageSource.initial(::first, next = ::next)).use { owner ->
            val bucket = owner.tested(::Mapped)
            bucket.load()
            bucket.loadNext()
            assertEquals(listOf(1, 2), bucket.value.get())
        }
        Bucket(RemoteSource.initial(::first, next = ::next), store).use { owner ->
            val bucket = owner.tested(::Mapped)
            bucket.load()
            assertEquals(listOf(1), bucket.value.get())
            bucket.loadNext()
            assertEquals(listOf(2), bucket.value.get())
            bucket.reset()
            assertFalse(bucket.isLoaded)
        }
    }

    @Test fun cancelledCallerStillRefreshesAfterSuccessfulEndpoint() = bucketScenario {
        val entered = CompletableDeferred<Unit>()
        val finish = CompletableDeferred<Unit>()
        Bucket(RemoteSource.snapshot { 3 }, LocalSource.memory(1)) {
            remote { _: Unit ->
                entered.complete(Unit)
                withContext(NonCancellable) { finish.await() }
            }
        }.use { owner ->
            val bucket = owner.tested(::Mapped)
            val edit = async { bucket.mutate() }
            entered.await()
            edit.cancel()
            finish.complete(Unit)
            assertFailsWith<CancellationException> { edit.await() }
            assertEquals(3, bucket.value.get())
        }
    }
}
