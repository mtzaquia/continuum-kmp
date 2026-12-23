package com.mtzaquia.continuum

import com.mtzaquia.continuum.Availability.*
import kotlinx.coroutines.*
import kotlinx.coroutines.flow.*
import kotlin.test.*

class CompositionTest {
    @Test fun combinedInputsReuseTheLatestValueOnEitherSide() = bucketScenario {
        val count = Bucket(LocalSource.memory(1)) { updateValue { _, value: Int -> value } }.tested(::Mapped)
        val label = MutableStateFlow("new")
        Composition(count.combine(Input(label))) { (n, text) -> "$n $text" }.use { summary ->
            assertEquals("1 new", summary.value.get())
            count.mutate(2)
            summary.snapshots.first { it.value == Available("2 new") }
            count.mutate(3)
            summary.snapshots.first { it.value == Available("3 new") }
            label.value = "read"
            summary.snapshots.first { it.value == Available("3 read") }
            count.reset()
            summary.snapshots.first { it.idle }
        }
    }

    @Test fun sourcesExposeLoadingObservationAndIndexedLookup() = bucketScenario {
        val pages = RemoteSource.initial(
            first = { Page(IdentifiedList(listOf("one"), String::length), 2) },
            next = { Page(IdentifiedList(listOf("xx"), String::length), null) },
        )
        val bucket = Bucket(pages) { updateItem({ id: Int -> id }) { item, _ -> item.uppercase() } }.tested(::Mapped)
        suspend fun <Feed> exercise(view: Feed)
            where Feed : Source<IdentifiedList<Int, String>>, Feed : Paginating,
                  Feed : RemoteLoading, Feed : Mutating<Mutation<Int, Unit>> {
            Composition(Input(view)) { it }.use { derived ->
                val source: Source<IdentifiedList<Int, String>> = derived
                source.load()
                assertFalse(source.isLoading)
                assertEquals(Available("one"), source[3])
                assertTrue(view.pagination.hasNextPage)
                view.loadNext()
                source.snapshots.first { it.value.get().size == 2 }
                assertEquals(Available("xx"), source[2])
                assertFalse(view.pagination.hasNextPage)
                assertEquals(Unit, view.mutate(3))
                assertEquals(Available("ONE"), view[3])
                view.load(LoadPolicy.Remote)
                assertEquals(Available("one"), view[3])
                assertEquals(Unavailable, view[2])
                assertTrue(view.pagination.hasNextPage)
            }
        }
        exercise(bucket)
    }

    @Test fun customSourceReceivesAutomaticLoadsUnlessExplicitlyAdapted() = bucketScenario {
        for (policy in CompositionLoadPolicy.entries) {
            val bucket = Bucket(
                local = LocalSource.memory(1),
                remote = RemoteSource.snapshot { 2 },
            ).tested(::Mapped)
            var calls = 0
            val policies = mutableListOf<CompositionLoadPolicy>()
            val custom = object : Source<Int> by bucket {
                override suspend fun load() {
                    calls++
                    bucket.load()
                }

                suspend fun load(policy: CompositionLoadPolicy) {
                    policies += policy
                    bucket.load(when (policy) {
                        CompositionLoadPolicy.Automatic -> LoadPolicy.Automatic
                        CompositionLoadPolicy.Local -> LoadPolicy.Local
                        CompositionLoadPolicy.RemoteWhenAvailable -> LoadPolicy.Remote
                    })
                }
            }
            Composition(custom, Input(custom)) { a, b -> a + b }.use {
                it.load(policy)
                assertEquals(2, it.value.get())
                assertTrue(policies.isEmpty())
            }
            val input = Input(id = custom, update = custom.snapshots, load = custom::load)
            Composition(input) { it }.use {
                it.load(policy)
                assertEquals(if (policy == CompositionLoadPolicy.RemoteWhenAvailable) 2 else 1, it.value.get())
            }
            assertEquals(1, calls)
            assertEquals(listOf(policy), policies)
        }
    }

    @Test fun separateExternalInputsDefaultToIndependentLoads() = scenario {
        val state = MutableStateFlow(Update(Available(1)))
        val calls = MutableStateFlow(0)
        fun input() = Input(update = state) { calls.update { it + 1 } }
        Composition(input(), input()) { a, b -> a + b }.use {
            it.load()
            assertEquals(2, calls.value)
            assertEquals(2, it.value.get())
        }
    }

    @Test fun requiredOptionalAndStateInputsRecomputeWithoutLoading() = bucketScenario {
        val currency = MutableStateFlow("EUR")
        val profile = Bucket(LocalSource.memory("me")).tested(::Mapped)
        val nickname = Bucket<String?>().tested(::Mapped)
        Composition(profile, nickname.optional(), Input(currency)) { name, nick, code ->
            "${nick ?: name} $code"
        }.use { result ->
            assertEquals("me EUR", result.value.get())
            currency.value = "GBP"
            result.snapshots.first { it.value == Available("me GBP") }
            profile.reset()
            result.snapshots.first { it.idle }
        }
    }

    @Test fun requiredAvailableNullCanTransform() = bucketScenario {
        val bucket = Bucket(LocalSource.memory<String?>(initialValue = null)).tested(::Mapped)
        Composition(Input(bucket)) { it ?: "anonymous" }.use {
            assertEquals("anonymous", it.value.get())
        }
    }

    @Test fun nestedSourcesLoadOncePerGraphAndPropagatePolicies() = scenario {
        val policies = mutableListOf<CompositionLoadPolicy>()
        val snapshots = MutableStateFlow(Update<Int>())
        fun input() = Input(id = snapshots, update = snapshots) { policy ->
            policies += policy
            snapshots.value = Update(Available(policies.size))
        }
        Composition(input()) { it * 2 }.use { child ->
            Composition(input(), child) { a, b -> a + b }.use { parent ->
                assertFalse(parent.isLoaded)
                parent.load(CompositionLoadPolicy.RemoteWhenAvailable)
                assertEquals(3, parent.value.get())
                parent.load(CompositionLoadPolicy.Local)
                assertEquals(6, parent.value.get())
                assertEquals(listOf(CompositionLoadPolicy.RemoteWhenAvailable, CompositionLoadPolicy.Local), policies)
            }
        }
    }

    @Test fun loadFailureKeepsDerivedValueAndNestedErrorsAreFlattened() = bucketScenario {
        val bucket = Bucket(
            remote = RemoteSource.snapshot<Int> { error("offline") },
            local = LocalSource.memory(4),
        ).tested(::Mapped)
        var mappings = 0
        Composition(Input(bucket), mapFailures = { mappings++; IllegalArgumentException("mapped") }) { it + 1 }.use { child ->
            Composition(Input(child)) { it * 2 }.use { parent ->
                parent.load(CompositionLoadPolicy.RemoteWhenAvailable)
                assertEquals(10, parent.value.get())
                assertEquals("mapped", child.error?.message)
                assertSame(child.error, child.updates.first().error)
                assertEquals(1, mappings)
                assertSame(bucket.error, assertIs<CompositionError>(parent.error).errors.single())
            }
        }
    }

    @Test fun transformFailureFollowsSourceErrorsAndDoesNotMutateSource() = bucketScenario {
        val bucket = Bucket(
            remote = RemoteSource.snapshot<String> { error("offline") },
            local = LocalSource.memory("cached"),
        ).tested(::Mapped)
        Composition(Input(bucket)) { check(it.isEmpty()) { "invalid" }; it }.use {
            it.load(CompositionLoadPolicy.RemoteWhenAvailable)
            assertFalse(it.isLoaded)
            assertEquals(listOf("offline", "invalid"), assertIs<CompositionError>(it.error).errors.map { e -> e.message })
            assertEquals("cached", bucket.value.get())
        }
    }

    @Test fun observeOnlyInputDoesNotTriggerLoad() = bucketScenario {
        var requests = 0
        val bucket = Bucket(remote = RemoteSource.snapshot { ++requests }).tested(::Mapped)
        Composition(Input(bucket, loadForwarding = LoadForwarding.Skip).optional()) { it ?: 0 }.use {
            it.load()
            assertEquals(0, requests)
            bucket.load()
            it.snapshots.first { state -> state.value == Available(1) }
        }
    }

    @Test fun relationshipsShareIdsRetryFailuresAndInvalidateEqualRefreshes() = bucketScenario {
        val owner = CoroutineScope(coroutineContext + SupervisorJob())
        try {
            val root = Bucket(remote = RemoteSource.snapshot { listOf(1, 2, 1) }).tested(::Mapped)
            val calls = MutableStateFlow(emptyList<Int>())
            var fail = true
            val joined = root.resolving(owner, { it }) {
                calls.update { ids -> ids + it }
                check(it != 2 || !fail) { "missing" }
                "user$it"
            }
            Composition(joined) { it }.use { result ->
                result.load()
                assertFalse(result.isLoaded)
                assertEquals("missing", result.error?.message)
                assertEquals(listOf(1, 2), calls.value.sorted())
                fail = false
                result.load()
                assertEquals(listOf(1, 2, 2), calls.value.sorted())
                assertEquals(listOf(1, 2, 1), result.value.get().root)
                assertEquals("user2", result.value.get().related[2])
                assertNull(result.error)
                result.load(CompositionLoadPolicy.RemoteWhenAvailable)
                assertEquals(listOf(1, 1, 2, 2, 2), calls.value.sorted())
                root.reset()
                result.snapshots.first { it.idle }
            }
        } finally {
            owner.cancel()
        }
    }

    @Test fun pendingReplacementsPreserveLastCompletePairAndDropRemovedIds() = scenario {
        val owner = CoroutineScope(coroutineContext + SupervisorJob())
        try {
            val root = MutableStateFlow(listOf(1))
            val started = CompletableDeferred<Unit>()
            val cancelled = CompletableDeferred<Unit>()
            val joined = Input(root).resolving(owner, { it }) {
                if (it == 2) {
                    started.complete(Unit)
                    try { awaitCancellation() } finally { cancelled.complete(Unit) }
                }
                it * 10
            }
            Composition(joined) { it }.use { result ->
                result.load()
                root.value = listOf(2)
                started.await()
                assertEquals(mapOf(1 to 10), result.value.get().related)
                root.value = listOf(3)
                cancelled.await()
                result.load()
                assertEquals(mapOf(3 to 30), result.value.get().related)
            }
        } finally {
            owner.cancel()
        }
    }
}
