package com.mtzaquia.continuum

import com.mtzaquia.continuum.Availability.*
import kotlinx.coroutines.*
import kotlinx.coroutines.flow.*
import kotlin.test.*

class CompositionTest {
    @Test fun requiredOptionalAndStateInputsRecomputeWithoutLoading() = scenario {
        val currency = MutableStateFlow("EUR")
        val profile = Bucket(LocalSource.memory("me"))
        val nickname = Bucket<String?>()
        Composition(Input(profile), Input(nickname).optional(), Input(currency)) { name, nick, code ->
            "${nick ?: name} $code"
        }.use { result ->
            assertEquals("me EUR", result.value.get())
            currency.value = "GBP"
            result.snapshots.first { it.value == Available("me GBP") }
            profile.reset()
            result.snapshots.first { it.idle }
        }
    }

    @Test fun requiredAvailableNullCanTransform() = scenario {
        val bucket = Bucket(LocalSource.memory<String?>(initialValue = null))
        Composition(Input(bucket)) { it ?: "anonymous" }.use {
            assertEquals("anonymous", it.value.get())
        }
    }

    @Test fun nestedSourcesLoadOncePerGraphAndPropagatePolicies() = scenario {
        val policies = mutableListOf<CompositionLoadPolicy>()
        val source = object : UpdateSource<Int> {
            override val snapshots = MutableStateFlow(Update<Int>())
            override suspend fun loadForComposition(policy: CompositionLoadPolicy) {
                policies += policy
                snapshots.value = Update(Available(policies.size))
            }
        }
        Composition(Input(source)) { it * 2 }.use { child ->
            Composition(Input(source), Input(child)) { a, b -> a + b }.use { parent ->
                assertFalse(parent.isLoaded)
                parent.load(CompositionLoadPolicy.RemoteWhenAvailable)
                assertEquals(3, parent.value.get())
                parent.load(CompositionLoadPolicy.Local)
                assertEquals(6, parent.value.get())
                assertEquals(listOf(CompositionLoadPolicy.RemoteWhenAvailable, CompositionLoadPolicy.Local), policies)
            }
        }
    }

    @Test fun loadFailureKeepsDerivedValueAndNestedErrorsAreFlattened() = scenario {
        val bucket = Bucket(
            remote = RemoteSource.snapshot<Int> { error("offline") },
            local = LocalSource.memory(4),
        )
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

    @Test fun transformFailureFollowsSourceErrorsAndDoesNotMutateSource() = scenario {
        val bucket = Bucket(
            remote = RemoteSource.snapshot<String> { error("offline") },
            local = LocalSource.memory("cached"),
        )
        Composition(Input(bucket)) { check(it.isEmpty()) { "invalid" }; it }.use {
            it.load(CompositionLoadPolicy.RemoteWhenAvailable)
            assertFalse(it.isLoaded)
            assertEquals(listOf("offline", "invalid"), assertIs<CompositionError>(it.error).errors.map { e -> e.message })
            assertEquals("cached", bucket.value.get())
        }
    }

    @Test fun observeOnlyInputDoesNotTriggerLoad() = scenario {
        var requests = 0
        val bucket = Bucket(remote = RemoteSource.snapshot { ++requests })
        Composition(Input(bucket, loads = false).optional()) { it ?: 0 }.use {
            it.load()
            assertEquals(0, requests)
            bucket.load()
            it.snapshots.first { state -> state.value == Available(1) }
        }
    }

    @Test fun relationshipsShareIdsRetryFailuresAndInvalidateEqualRefreshes() = scenario {
        val owner = CoroutineScope(coroutineContext + SupervisorJob())
        try {
            val root = Bucket(remote = RemoteSource.snapshot { listOf(1, 2, 1) })
            val calls = mutableListOf<Int>()
            var fail = true
            val joined = Input(root).resolving(owner, { it }) {
                calls += it
                check(it != 2 || !fail) { "missing" }
                "user$it"
            }
            Composition(joined) { it }.use { result ->
                result.load()
                assertFalse(result.isLoaded)
                assertEquals("missing", result.error?.message)
                assertEquals(listOf(1, 2), calls.sorted())
                fail = false
                result.load()
                assertEquals(listOf(1, 2, 2), calls.sorted())
                assertEquals(listOf(1, 2, 1), result.value.get().root)
                assertEquals("user2", result.value.get().related[2])
                assertNull(result.error)
                result.load(CompositionLoadPolicy.RemoteWhenAvailable)
                assertEquals(listOf(1, 1, 2, 2, 2), calls.sorted())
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
