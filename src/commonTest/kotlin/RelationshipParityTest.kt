package com.mtzaquia.continuum

import com.mtzaquia.continuum.Availability.*
import kotlinx.coroutines.*
import kotlinx.coroutines.flow.*
import kotlin.coroutines.ContinuationInterceptor
import kotlin.test.*
import kotlin.time.Duration
import kotlin.time.Duration.Companion.seconds
import kotlin.time.TestTimeSource

class RelationshipParityTest {
    private fun relationships(block: suspend CoroutineScope.(CoroutineScope) -> Unit) =
        scenario { withOwner(block) }

    private fun bucketRelationships(block: suspend BucketScenario.(CoroutineScope) -> Unit) =
        bucketScenario { withOwner(block) }

    private suspend fun <S : CoroutineScope> S.withOwner(block: suspend S.(CoroutineScope) -> Unit) {
        val owner = CoroutineScope(coroutineContext + SupervisorJob())
        try { block(owner) } finally { owner.cancel() }
    }

    @Test fun mappedRelationshipUsesDomainIdsAndFollowsTheOriginalRefreshAndReset() = relationships { owner ->
        data class Post(val authorId: Int)
        var loads = 0
        val base = Bucket(RemoteSource.snapshot { loads++; listOf("7", "7") })
        val posts = Mapped(base) { records -> records.map { Post(it.toInt()) } }
        val lookups = MutableStateFlow(emptyList<Int>())
        val authors = Input(posts).resolving(owner, Post::authorId) { id ->
            lookups.updateAndGet { it + id }.size
        }
        Composition(base, authors) { records, pair ->
            records.size to pair.related.getValue(pair.root.first().authorId)
        }.use { rows ->
            rows.load(CompositionLoadPolicy.Local)
            assertFalse(rows.isLoaded)
            assertEquals(0, loads)
            rows.load(CompositionLoadPolicy.RemoteWhenAvailable)
            assertEquals(1, loads)
            assertEquals(2 to 1, rows.value.get())
            base.load(LoadPolicy.Remote)
            rows.snapshots.first { it.value == Available(2 to 2) }
            assertEquals(listOf(7, 7), lookups.value)
            base.reset()
            rows.snapshots.first { it.idle }
            assertFalse(posts.isLoaded)
        }
    }

    @Test fun pendingLookupUsesStoredRecordAfterSilentOptimisticReplacement() = relationships { owner ->
        data class Record(val id: Int)
        class Post(val record: Record)
        val optimistic = Record(7)
        val stored = Record(7)
        val writing = CompletableDeferred<Unit>()
        val finishWrite = CompletableDeferred<Unit>()
        val base = Bucket(LocalSource.read({ Available(emptyList<Record>()) }) {
            writing.complete(Unit)
            finishWrite.await()
            Available(listOf(stored))
        }) { updateValue { _, record: Record -> listOf(record) } }
        val posts = Mapped(base) { it.map(::Post) }
        posts.load()
        val edit = launch { posts.mutate(optimistic) }
        writing.await()
        assertSame(optimistic, posts.value.get().single().record)

        val resolving = CompletableDeferred<Unit>()
        val finishLookup = CompletableDeferred<Unit>()
        var calls = 0
        val authors = posts.resolving(owner, { it.record.id }) { id ->
            calls++
            resolving.complete(Unit)
            finishLookup.await()
            "author $id"
        }
        Composition(authors) { it }.use { rows ->
            resolving.await()
            finishWrite.complete(Unit)
            edit.join()
            assertSame(stored, posts.value.get().single().record)
            finishLookup.complete(Unit)
            val pair = rows.snapshots.first { it.value.isAvailable }.value.get()
            assertSame(stored, pair.root.single().record)
            assertEquals("author 7", pair.related[7])
            assertEquals(1, calls)
        }
    }

    @Test fun skippedRootStillResolvesObservedIdsAndRetriesFailures() = bucketRelationships { owner ->
        for (rule in listOf(LoadForwarding.Skip, LoadForwarding.IfUnavailable)) {
            var loads = 0
            var lookups = 0
            val posts = Bucket(RemoteSource.snapshot { loads++; listOf(1) }).tested(::Mapped)
            val authors = Input(posts, loadForwarding = rule).resolving(owner, { it }) { id ->
                if (++lookups == 1) error("retry")
                id
            }
            Composition(authors.optional()) { it?.related?.get(1) ?: 0 }.use { rows ->
                rows.load(CompositionLoadPolicy.RemoteWhenAvailable)
                if (rule == LoadForwarding.Skip) {
                    assertEquals(0, loads)
                    assertEquals(0, rows.value.get())
                    posts.load()
                }
                rows.snapshots.first { it.error != null }
                rows.load(CompositionLoadPolicy.RemoteWhenAvailable)
                assertEquals(1, rows.value.get())
                assertNull(rows.error)
                assertEquals(1, loads)
                assertEquals(2, lookups)
            }
        }
    }

    @Test fun optionalRelationshipCanOmitBothRootAndLookupErrorsAndRetry() = bucketRelationships { owner ->
        var loads = 0
        var lookups = 0
        val posts = Bucket(RemoteSource.snapshot {
            if (++loads == 1) error("root")
            listOf(1)
        }).tested(::Mapped)
        val authors = Input(posts, LoadForwarding.IfUnavailable).resolving(owner, { it }) { id ->
            if (++lookups == 1) error("lookup")
            id
        }
        Composition(authors.optional()) { it?.related?.get(1) ?: 0 }.use { reporting ->
            Composition(authors.optional(ignoringErrors = true)) { it?.related?.get(1) ?: 0 }.use { quiet ->
                for (failure in listOf("root", "lookup")) {
                    quiet.load(CompositionLoadPolicy.RemoteWhenAvailable)
                    reporting.snapshots.first { it.error?.message == failure }
                    assertEquals(Update(Available(0)), quiet.updates.first())
                }
                quiet.load(CompositionLoadPolicy.RemoteWhenAvailable)
                assertEquals(Update(Available(1)), quiet.snapshots.value)
                reporting.snapshots.first { it == Update(Available(1)) }
                assertEquals(2, loads)
                assertEquals(2, lookups)
            }
        }
    }

    @Test fun remoteMutationRefreshResolvesUnchangedRootIdsAgain() = bucketRelationships { owner ->
        val root = Bucket(RemoteSource.snapshot { listOf(1) }) { remote { _: Unit -> Unit } }.tested(::Mapped)
        var calls = 0
        val input = root.resolving(owner, { it }) { ++calls }
        Composition(input) { it.related.getValue(1) }.use { result ->
            root.load()
            result.snapshots.first { it.value == Available(1) }
            root.mutate()
            result.snapshots.first { it.value == Available(2) }
            assertEquals(2, calls)
        }
    }

    @Test fun resolverRunsOnWorkersAndKeepsRootOrderAndDuplicates() = bucketRelationships { owner ->
        assertNotSame(Dispatchers.Default, owner.coroutineContext[ContinuationInterceptor])
        val calls = MutableStateFlow(emptyList<Int>())
        val root = Bucket(LocalSource.memory(listOf(2, 1, 2))).tested(::Mapped)
        val input = root.resolving(owner, { it }) { id ->
            check(currentCoroutineContext()[ContinuationInterceptor] === Dispatchers.Default) { "Expected worker dispatcher" }
            calls.update { it + id }
            calls.first { it.size >= 2 }
            check(currentCoroutineContext()[ContinuationInterceptor] === Dispatchers.Default) { "Expected worker dispatcher" }
            id.toString()
        }
        Composition(input) { pair -> pair.root.map { pair.related.getValue(it) } }.use { rows ->
            rows.load()
            assertNull(rows.error)
            assertEquals(listOf("2", "1", "2"), rows.value.get())
            rows.load()
            assertEquals(listOf(1, 2), calls.value.sorted())
        }
    }

    @Test fun firstErrorFollowsRootOrderEvenWhenLookupCompletionIsReversed() = bucketRelationships { owner ->
        val ids = Bucket(LocalSource.memory(listOf(2, 1, 2))) {
            updateValue { _, next: List<Int> -> next }
        }.tested(::Mapped)
        val secondFailed = CompletableDeferred<Unit>()
        val calls = MutableStateFlow(emptyList<Int>())
        val input = ids.resolving(owner, { it }) { id ->
            calls.update { it + id }
            // The first ID waits until the second resolver has actually finished.
            if (id == 2) secondFailed.await()
            else currentCoroutineContext().job.invokeOnCompletion { secondFailed.complete(Unit) }
            error("missing $id")
        }
        Composition(input) { it.root }.use { result ->
            result.snapshots.first { it.error != null }
            assertEquals("missing 2", result.error?.message)
            ids.mutate(listOf(1, 2))
            result.snapshots.first { it.error?.message == "missing 1" }
            assertEquals(listOf(1, 2), calls.value.sorted())
            ids.mutate(emptyList())
            result.snapshots.first { it.value == Available(emptyList<Int>()) }
            assertNull(result.error)
        }
    }

    @Test fun overlappingLoadNeverRetriesANewerFailure() = relationships { owner ->
        val gate = CompletableDeferred<Unit>()
        val entered = CompletableDeferred<Unit>()
        val root = Input(update = MutableStateFlow(Update(Available(listOf(1))))) { policy ->
            if (policy == CompositionLoadPolicy.Local) { entered.complete(Unit); gate.await() }
        }
        var calls = 0
        val input = root.resolving(owner, { it }) { check(++calls >= 3); it }
        Composition(input) { it.root }.use { result ->
            result.snapshots.first { it.error != null }
            val slow = async { result.load(CompositionLoadPolicy.Local) }
            entered.await()
            result.load()
            gate.complete(Unit)
            slow.await()
            assertEquals(2, calls)
            assertNotNull(result.error)
            result.load()
            assertEquals(3, calls)
            assertNull(result.error)
        }
    }

    @Test fun incompleteFailureIsNotRetriedByAJoiningLoad() = relationships { owner ->
        val calls = MutableStateFlow(emptyList<Int>())
        val delayed = CompletableDeferred<Int>()
        val input = Input(MutableStateFlow(listOf(1, 2))).resolving(owner, { it }) {
            calls.update { ids -> ids + it }
            if (it == 1) error("failed")
            delayed.await()
        }
        Composition(input) { it.root }.use { rows ->
            calls.first { it.size == 2 }
            assertNull(rows.error)
            val joining = async(start = CoroutineStart.UNDISPATCHED) { rows.load() }
            delayed.complete(2)
            joining.await()
            assertEquals(listOf(1, 2), calls.value.sorted())
            assertNotNull(rows.error)
        }
    }

    @Test fun sharedChildUsesOneRootFetchAndParallelLookupsForMissingIds() = bucketRelationships { owner ->
        var loads = 0
        val root = Bucket(remote = RemoteSource.snapshot { loads++; listOf(1, 2, 3, 2) }).tested(::Mapped)
        val calls = MutableStateFlow(emptyList<Int>())
        val replies = listOf(2, 3).associateWith { CompletableDeferred<String>() }
        val input = Input(root).resolving(owner, { it }) {
            if (it == 1) "cached" else {
                calls.update { ids -> ids + it }
                replies.getValue(it).await()
            }
        }
        Composition(input) { it }.use { child ->
            Composition(Input(child), Input(root)) { pair, ids -> pair.related.size + ids.size }.use { parent ->
                val load = async { parent.load(CompositionLoadPolicy.RemoteWhenAvailable) }
                calls.first { it.size == 2 }
                assertFalse(child.isLoaded)
                assertTrue(child.isLoading)
                replies.forEach { (key, result) -> result.complete(key.toString()) }
                load.await()
                assertEquals(1, loads)
                assertEquals(7, parent.value.get())
                assertEquals("cached", child.value.get().related[1])
                assertEquals(listOf(2, 3), calls.value.sorted())
            }
        }
    }

    @Test fun failedPageLookupRetriesOnlyFailedIdsWithoutFetchingAnotherPage() = bucketRelationships { owner ->
        var pages = 0
        val root = Bucket(remote = RemoteSource.initial(
            first = { Page(listOf(1), 2) }, next = { pages++; Page(listOf(2, 3), null) },
        )).tested(::Mapped)
        val calls = MutableStateFlow(emptyList<Int>())
        val retry = CompletableDeferred<Int>()
        val started = CompletableDeferred<Unit>()
        val input = Input(root).resolving(owner, { it }) { id ->
            calls.update { it + id }
            if (id == 3) {
                check(calls.value.count { it == 3 } > 1)
                started.complete(Unit)
                retry.await()
            } else id
        }
        Composition(input) { it.root }.use { rows ->
            rows.load()
            root.loadNext()
            rows.snapshots.first { it.error != null }
            assertEquals(listOf(1), rows.value.get())
            val load = async { rows.load() }
            started.await()
            assertNotNull(rows.error)
            assertTrue(rows.isLoading)
            retry.complete(3)
            load.await()
            assertEquals(listOf(1, 2, 3), rows.value.get())
            assertNull(rows.error)
            assertEquals(1, pages)
            assertEquals(listOf(1, 2, 3, 3), calls.value.sorted())
        }
    }

    @Test fun pageArrivingDuringLoadExtendsItsWait() = bucketRelationships { owner ->
        val root = Bucket(remote = RemoteSource.initial(
            first = { Page(listOf(1), 2) }, next = { Page(listOf(1, 2), null) },
        )).tested(::Mapped)
        val calls = MutableStateFlow(emptyList<Int>())
        val started = List(3) { CompletableDeferred<Unit>() }
        val replies = List(3) { CompletableDeferred<Int>() }
        val input = Input(root).resolving(owner, { it }) {
            calls.update { ids -> ids + it }
            started[it].complete(Unit)
            replies[it].await()
        }
        Composition(input) { it.root }.use { rows ->
            val loading = async { rows.load() }
            started[1].await()
            root.loadNext()
            started[2].await()
            replies[1].complete(1)
            yield()
            assertTrue(rows.isLoading)
            assertFalse(rows.isLoaded)
            replies[2].complete(2)
            loading.await()
            assertEquals(listOf(1, 1, 2), rows.value.get())
            assertEquals(listOf(1, 2), calls.value)
        }
    }

    @Test fun cachedPairSurvivesValidationUntilReplacementIsComplete() = bucketRelationships { owner ->
        val reply = CompletableDeferred<List<Int>>()
        val lookup = CompletableDeferred<String>()
        val resolving = CompletableDeferred<Unit>()
        val root = Bucket(
            remote = RemoteSource.snapshot(Duration.ZERO) { reply.await() },
            local = LocalSource.read({ Available(listOf(1)) }) { it.payload },
        ).tested(::Mapped)
        val input = Input(root).resolving(owner, { it }) {
            if (it == 1) "one" else { resolving.complete(Unit); lookup.await() }
        }
        Composition(input) { it.related }.use { rows ->
            val loading = async { rows.load() }
            rows.snapshots.first { it.value.isAvailable }
            reply.complete(listOf(2))
            resolving.await()
            assertEquals(mapOf(1 to "one"), rows.value.get())
            lookup.complete("two")
            loading.await()
            assertEquals(mapOf(2 to "two"), rows.value.get())
        }
    }

    @Test fun expiredRefreshThroughChildInvalidatesEvenAnEqualRoot() = bucketRelationships { owner ->
        val time = TestTimeSource()
        var attempts = 0
        val original = Bucket(remote = RemoteSource.snapshot(1.seconds) { listOf(1) })
        val root = original.tested(::Mapped)
        original.clock = time
        Composition(Input(root)) { it }.use { child ->
            val input = Input(child).resolving(owner, { it }) { check(++attempts != 2); attempts }
            Composition(input) { it.related.getValue(1) }.use { rows ->
                rows.load()
                rows.load()
                assertEquals(1, attempts)
                time += 1.seconds
                rows.load()
                assertEquals(1, rows.value.get())
                assertNotNull(rows.error)
                assertNull(root.error)
                rows.load()
                assertEquals(3, rows.value.get())
                assertNull(rows.error)
            }
        }
    }

    @Test fun cancelledWaiterLeavesLookupAliveAndResetRevokesItsResult() = bucketRelationships { owner ->
        val root = Bucket(LocalSource.memory(listOf(1))).tested(::Mapped)
        val entered = CompletableDeferred<Unit>()
        val release = CompletableDeferred<Unit>()
        var calls = 0
        val input = Input(root).resolving(owner, { it }) {
            calls++
            entered.complete(Unit)
            withContext(NonCancellable) { release.await() }
            it
        }
        Composition(input) { it.root }.use { rows ->
            val waiter = launch(start = CoroutineStart.UNDISPATCHED) { rows.load() }
            entered.await()
            waiter.cancelAndJoin()
            assertFalse(rows.isLoading)
            val next = async(start = CoroutineStart.UNDISPATCHED) { rows.load() }
            root.reset()
            release.complete(Unit)
            next.await()
            assertTrue(rows.snapshots.value.idle)
            assertEquals(1, calls)
        }
    }

    @Test fun removedIdsAreEvictedAndCancellingOwnerStopsObservation() = relationships { owner ->
        val root = MutableStateFlow(listOf(1))
        val calls = MutableStateFlow(emptyList<Int>())
        val stopped = CompletableDeferred<Unit>()
        val input = Input(root).resolving(owner, { it }) {
            calls.update { ids -> ids + it }
            if (it == 3) try { awaitCancellation() } finally { stopped.complete(Unit) }
            it
        }
        Composition(input) { it.root }.use { rows ->
            rows.load()
            root.value = listOf(2)
            rows.load()
            root.value = listOf(1)
            rows.load()
            assertEquals(listOf(1, 2, 1), calls.value)
            root.value = listOf(3)
            val load = launch { rows.load() }
            calls.first { 3 in it }
            owner.cancel()
            stopped.await()
            load.join()
            root.subscriptionCount.first { it == 0 }
            assertFalse(rows.isLoading)
        }
    }
}
