package com.mtzaquia.continuum

import com.mtzaquia.continuum.Availability.*
import kotlinx.coroutines.*
import kotlinx.coroutines.flow.*
import kotlin.test.*

// Model a collector that has not resumed yet. Only a synchronous sample can
// see the change, so the background subscription cannot hide a missing check.
@OptIn(ExperimentalForInheritanceCoroutinesApi::class)
private class DelayedKey(private val events: MutableStateFlow<Int> = MutableStateFlow(0)) :
    StateFlow<Int> by events {
    private val current = MutableStateFlow(0)
    override val value get() = current.value
    fun advance() { current.value++ }
}

class InvalidationKeyTest {
    @Test fun reentrantResetReadsSeeClearedStateThroughNestedAndOptionalViews() = bucketScenario {
        val key = DelayedKey()
        val fetch = CompletableDeferred<Unit>()
        val remote = RemoteSource.initial({ Page(listOf(1), 2) }) { _: Int ->
            fetch.complete(Unit)
            awaitCancellation()
        }
        Bucket(remote, invalidationKey = key).use { owner ->
            val bucket = owner.tested(::Mapped)
            bucket.load()
            val indexed = Mapped(owner) { IdentifiedList(it) { id -> id } }
            Composition(Input(indexed, loadForwarding = LoadForwarding.Skip)) { it.size }.use { count ->
                Composition(count.optional()) { it ?: -1 }.use { parent ->
                    assertEquals(1, parent.value.get())
                    val page = async { bucket.loadNext() }
                    fetch.await()
                    val observer = async(Dispatchers.Unconfined) {
                        bucket.snapshots.first { it.idle }
                        assertEquals(Unavailable, indexed[1])
                        assertEquals(-1, parent.value.get())
                        assertEquals(Unavailable, count.value)
                        assertFalse(bucket.isLoading)
                        assertEquals(PaginationState(), bucket.pagination)
                    }
                    key.advance()
                    assertEquals(-1, parent.value.get())
                    observer.await()
                    assertFailsWith<CancellationException> { page.await() }
                }
            }
        }
    }

    @Test fun invalidatingDuringPublicationCannotReplayTheObsoleteResponse() = bucketScenario {
        val key = DelayedKey()
        Bucket(RemoteSource.snapshot { 7 }, invalidationKey = key).use { owner ->
            val bucket = owner.tested(::Mapped)
            val watcher = async(Dispatchers.Unconfined) {
                bucket.snapshots.first { it.value.isAvailable }
                key.advance()
                assertFalse(bucket.isLoading)
                assertFalse(bucket.isLoaded)
            }
            bucket.load()
            watcher.await()
            assertTrue(bucket.snapshots.value.idle)
            val next = async(start = CoroutineStart.UNDISPATCHED) { bucket.updates.first() }
            assertFalse(next.isCompleted)
            bucket.load()
            assertEquals(7, next.await().value.get())
        }
    }

    @Test fun invalidatingDuringLoadingPreventsDispatch() = bucketScenario {
        val key = DelayedKey()
        val calls = MutableStateFlow(0)
        Bucket(RemoteSource.snapshot { calls.value++; 1 }, invalidationKey = key).use { owner ->
            val bucket = owner.tested(::Mapped)
            val watcher = async(Dispatchers.Unconfined) {
                bucket.loading.first { it }
                key.advance()
                assertFalse(bucket.isLoading)
            }
            bucket.load()
            watcher.await()
            assertTrue(bucket.snapshots.value.idle)
            assertEquals(0, calls.value)
        }
    }

    @Test fun invalidatingDuringOptimisticEditSkipsPersistence() = bucketScenario {
        val key = DelayedKey()
        val writes = mutableListOf<LocalWrite<Int>>()
        val store = LocalSource.read({ Available(1) }) { writes += it; it.payload }
        Bucket(store, invalidationKey = key) { updateValue { _, n: Int -> n } }.use { owner ->
            val bucket = owner.tested(::Mapped)
            bucket.load()
            val watcher = async(Dispatchers.Unconfined) {
                bucket.snapshots.first { it.value == Available(2) }
                key.advance()
            }
            assertFailsWith<CancellationException> { bucket.mutate(2) }
            watcher.await()
            assertFalse(bucket.isLoaded)
            bucket.load()
            assertEquals(listOf<LocalWrite<Int>>(LocalWrite.Reset), writes)
            assertEquals(1, bucket.value.get())
        }
    }

    @Test fun queuedLookupChecksTheKeyBeforeDispatch() = bucketScenario {
        val key = DelayedKey()
        val calls = MutableStateFlow(0)
        Bucket(LocalSource.memory(listOf(1)), invalidationKey = key).use { owner ->
            val bucket = owner.tested(::Mapped)
            val scope = CoroutineScope(coroutineContext + SupervisorJob())
            try {
                // The lookup is queued on this runBlocking event loop until we yield.
                val relation = bucket.resolving(scope, { it }) { calls.value++; it }
                key.advance()
                yield()
                Composition(relation) { it.root }.use {
                    it.load()
                    assertFalse(it.isLoaded)
                    assertEquals(0, calls.value)
                }
            } finally { scope.cancel() }
        }
    }

    @Test fun optionalRootDropsOldResultsEvenWhenItsFallbackHasTheSameIds() = bucketScenario {
        val key = DelayedKey()
        val started = CompletableDeferred<Unit>()
        val release = CompletableDeferred<Unit>()
        val scope = CoroutineScope(coroutineContext + SupervisorJob())
        try {
            Bucket(LocalSource.memory(listOf(1)), invalidationKey = key).use { owner ->
                val bucket = owner.tested(::Mapped)
                Composition(bucket.optional()) { it ?: listOf(1) }.use { root ->
                    val relation = root.resolving(scope, { it }) {
                        val generation = key.value
                        if (generation == 1) { started.complete(Unit); release.await() }
                        generation
                    }
                    Composition(relation) { it.related.getValue(1) }.use { rows ->
                        rows.load()
                        assertEquals(0, rows.value.get())
                        key.advance()
                        assertFalse(rows.isLoaded)
                        started.await()
                        key.advance()
                        release.complete(Unit)
                        rows.snapshots.first { it.value.isAvailable }
                        assertEquals(2, rows.value.get())
                    }
                }
            }
        } finally { scope.cancel() }
    }

    @Test fun equalSelectedKeysKeepSeedMappingAndSubscriptionWarm() = scenario {
        val session = MutableStateFlow(0)
        val key = session.invalidationKey { if (it < 2) 1 else null }
        var conversions = 0
        Bucket(LocalSource.memory(5), invalidationKey = key) { updateValue { _, n: Int -> n } }.use { owner ->
            val mapped = Mapped(owner) { conversions++; Any() }
            val updates = mapped.updates.take(3).produceIn(this)
            val first = updates.receive().value.get()
            session.value++
            mapped.load()
            assertSame(first, mapped.value.get())
            owner.mutate(6)
            assertSame(mapped.value.get(), updates.receive().value.get())
            assertEquals(2, conversions)
            session.value++
            assertFalse(mapped.isLoaded)
            assertTrue(updates.receive().idle)
        }
    }

    @Test fun revokedQueuedEditsReturnBeforeRunningEndpointAndSkipRefresh() = bucketScenario {
        val key = DelayedKey()
        val entered = CompletableDeferred<Unit>()
        val reply = CompletableDeferred<Unit>()
        val calls = MutableStateFlow(emptyList<Int>())
        val remote = RemoteSource.snapshot { calls.update { it + 0 }; 0 }
        Bucket(remote, LocalSource.memory(1), invalidationKey = key) {
            remote { n: Int ->
                calls.update { it + n }
                entered.complete(Unit)
                reply.await()
                n
            }
        }.use { owner ->
            val bucket = owner.tested(::Mapped)
            val running = async { bucket.mutate(1) }
            entered.await()
            val queued = (2..3).map { async(start = CoroutineStart.UNDISPATCHED) { bucket.mutate(it) } }
            try {
                key.advance()
                assertFalse(bucket.isLoaded)
                queued.forEach { assertFailsWith<CancellationException> { it.await() } }
                assertFalse(running.isCompleted)
            } finally { reply.complete(Unit) }
            assertEquals(1, running.await())
            assertEquals(listOf(1), calls.value)
            assertTrue(bucket.snapshots.value.idle)
        }
    }

    @Test fun aLateResponseCannotReserveStorage() = bucketScenario {
        val key = DelayedKey()
        val writes = mutableListOf<LocalWrite<Int>>()
        val entered = CompletableDeferred<Unit>()
        val reply = CompletableDeferred<Int>()
        val local = LocalSource.read({ Unavailable }) { request: LocalWrite<Int> ->
            writes += request
            request.payload
        }
        Bucket(RemoteSource.snapshot { entered.complete(Unit); reply.await() }, local, invalidationKey = key).use { owner ->
            val bucket = owner.tested(::Mapped)
            val load = async { bucket.load(LoadPolicy.Remote) }
            entered.await()
            key.advance()
            reply.complete(2)
            load.await()
            bucket.load(LoadPolicy.Local)
            assertEquals(listOf<LocalWrite<Int>>(LocalWrite.Reset), writes)
            assertTrue(bucket.snapshots.value.idle)
        }
    }

    @Test fun changedKeyHoldsNewReadsAndEditsUntilCleanupAndRetriesOnlyOnChange() = bucketScenario {
        val key = DelayedKey()
        val started = CompletableDeferred<Unit>()
        val finish = CompletableDeferred<Unit>()
        val calls = mutableListOf<String>()
        val store = LocalSource.read({
            calls += "read"
            Available(1)
        }) { request ->
            if (request == LocalWrite.Reset) {
                calls += "reset"
                started.complete(Unit)
                finish.await()
                error("retained")
            }
            request.payload
        }
        Bucket(RemoteSource.snapshot { 0 }, store, invalidationKey = key) {
            remote { _: Unit -> calls += "edit"; error("stop") }
        }.use { owner ->
            val bucket = owner.tested(::Mapped)
            bucket.load()
            key.advance()
            val read = async(start = CoroutineStart.UNDISPATCHED) { bucket.load() }
            started.await()
            val edit = async(start = CoroutineStart.UNDISPATCHED) { runCatching { bucket.mutate() } }
            assertTrue(bucket.snapshots.value.idle)
            assertFalse(read.isCompleted)
            assertFalse(edit.isCompleted)
            finish.complete(Unit)
            read.await()
            assertEquals("stop", edit.await().exceptionOrNull()?.message)
            assertEquals(listOf("read", "reset", "edit", "read"), calls)
            assertEquals(1, bucket.value.get())
            key.advance()
            assertFailsWith<IllegalStateException> { bucket.reset() }
            assertEquals(2, calls.count { it == "reset" })
            assertTrue(bucket.snapshots.value.idle)
        }
    }

    @Test fun idleKeyObservationRearmsAfterFailureAndStopsOnClose() = scenario {
        val generation = MutableStateFlow(0)
        val resets = MutableStateFlow(0)
        val store = LocalSource.read({ Available(1) }) {
            check(it == LocalWrite.Reset)
            resets.value++
            check(resets.value > 1)
            Unavailable
        }
        Bucket(store, invalidationKey = generation).use {
            repeat(2) { index ->
                generation.value++
                resets.first { count -> count == index + 1 }
            }
        }
        generation.subscriptionCount.first { it == 0 }
    }

    @Test fun runningEndpointReturnsOutputWithoutConfirmingIntoNewSession() = bucketScenario {
        val key = DelayedKey()
        val entered = CompletableDeferred<Unit>()
        val reply = CompletableDeferred<Int>()
        Bucket(RemoteSource.snapshot { 0 }, LocalSource.memory(1), invalidationKey = key) {
            updateValue({ _, _: Unit -> 2 }) {
                entered.complete(Unit)
                MutationConfirmation.updated(reply.await())
            }
        }.use { owner ->
            val bucket = owner.tested(::Mapped)
            val edit = async { bucket.mutate() }
            entered.await()
            assertEquals(2, bucket.value.get())
            key.advance()
            reply.complete(3)
            assertEquals(3, edit.await())
            assertTrue(bucket.snapshots.value.idle)
        }
    }

    @Test fun partitionKeysAreIndependentAndFirstReadChecksTheCurrentSession() = scenario {
        val keys = List(2) { DelayedKey() }
        val owners = Partitioned { id: Int ->
            Bucket(LocalSource.memory(IdentifiedList(listOf(id)) { it }), invalidationKey = keys[id])
        }
        val views = Mapped(owners) { it }
        try {
            assertEquals(Available(0), views[0][0])
            assertEquals(Available(1), views[1][1])
            keys[0].advance()
            assertEquals(Unavailable, views[0][0])
            assertEquals(Available(1), views[1][1])
        } finally { owners[0].close(); owners[1].close() }
    }
}
