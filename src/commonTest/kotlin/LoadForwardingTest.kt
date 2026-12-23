package com.mtzaquia.continuum

import com.mtzaquia.continuum.Availability.*
import com.mtzaquia.continuum.CompositionLoadPolicy.*
import com.mtzaquia.continuum.LoadForwarding.*
import kotlinx.coroutines.flow.*
import kotlin.test.*

class LoadForwardingTest {
    @Test fun optionalInputChecksTheSourceOnEachRequestAndPreservesThePolicy() = bucketScenario {
        for (policy in CompositionLoadPolicy.entries) {
            val generation = MutableStateFlow(0)
            val calls = mutableListOf<String>()
            Bucket(
                local = LocalSource.read({ calls += "local"; Available(1) }) { it.payload },
                remote = RemoteSource.snapshot { calls += "remote"; 2 },
                invalidationKey = generation,
            ).use { owner ->
                val source = owner.tested(::Mapped)
                Composition(Input(source, IfUnavailable).optional()) { it ?: -1 }.use { result ->
                    assertEquals(-1, result.value.get())
                    result.load(policy)
                    val remote = policy == RemoteWhenAvailable
                    val first = if (remote) "remote" else "local"
                    assertEquals(if (remote) 2 else 1, result.value.get())

                    source.markStale()
                    for (request in CompositionLoadPolicy.entries) result.load(request)
                    assertEquals(listOf(first), calls)

                    source.reset()
                    result.load(RemoteWhenAvailable)
                    assertEquals(2, result.value.get())
                    generation.value++
                    result.load(Local)
                    assertEquals(1, result.value.get())
                    assertEquals(listOf(first, "remote", "local"), calls)
                }
            }
        }
    }

    @Test fun initialFailureRetriesButAvailableNullAndEmptyListSkipForcedLoads() = bucketScenario {
        var fetches = 0
        var reads = 0
        val profile = Bucket(RemoteSource.snapshot<Int?> {
            if (++fetches == 1) error("offline")
            null
        }).tested(::Mapped)
        val rows = Bucket(LocalSource.read({ reads++; Available(emptyList<Int>()) }) { it.payload }).tested(::Mapped)
        Composition(Input(profile, IfUnavailable), Input(rows, IfUnavailable)) { id, items ->
            id to items
        }.use { result ->
            result.load(RemoteWhenAvailable)
            assertFalse(result.isLoaded)
            assertNotNull(result.error)
            result.load(RemoteWhenAvailable)
            assertEquals(null to emptyList<Int>(), result.value.get())
            assertNull(result.error)
            result.load(RemoteWhenAvailable)
            assertEquals(2, fetches)
            assertEquals(1, reads)
        }
    }

    @Test fun nestedInputKeepsObservingRefreshErrorsAndRecoveryWhileSkippingLoads() = bucketScenario {
        for (rule in listOf(IfUnavailable, Skip)) {
            var requests = 0
            val source = Bucket(RemoteSource.snapshot {
                if (++requests == 2) error("offline")
                requests
            }).tested(::Mapped)
            Composition(source) { it * 2 }.use { child ->
                Composition(Input(child, rule)) { it }.use { parent ->
                    if (rule == Skip) child.load() else parent.load()
                    child.load(RemoteWhenAvailable)
                    val failed = parent.snapshots.first { it.error != null }
                    assertEquals(2, failed.value.get())
                    parent.load(RemoteWhenAvailable)
                    assertEquals(2, requests)
                    assertNotNull(parent.error)
                    child.load(RemoteWhenAvailable)
                    parent.snapshots.first { it.value == Available(6) && it.error == null }
                }
            }
        }
    }

    @Test fun skippedPathsDoNotClaimTheSharedLoadAcrossMappedAndNestedInputs() = scenario {
        var requests = 0
        val source = Bucket(RemoteSource.snapshot { ++requests }, LocalSource.memory(0))
        val mapped = Mapped(source) { it * 10 }
        Composition(Input(mapped, Always)) { it }.use { child ->
            for (rule in LoadForwarding.entries) {
                val next = requests + 1
                Composition(child, Input(source, rule), Input(mapped, rule)) { a, b, c -> a + b + c }.use {
                    it.load(RemoteWhenAvailable)
                    assertEquals(next, requests)
                    assertEquals(21 * next, it.value.get())
                }
            }
        }
    }

    @Test fun customSourceForwardsPlainLoadOnlyWhenEligible() = bucketScenario {
        for (rule in LoadForwarding.entries) {
            val bucket = Bucket(RemoteSource.snapshot { 2 }, LocalSource.memory(1)).tested(::Mapped)
            var requests = 0
            val source = object : Source<Int> by bucket {
                override suspend fun load() {
                    requests++
                    bucket.load()
                }
            }
            Composition(Input(source, rule)) { it }.use { result ->
                result.load(RemoteWhenAvailable)
                assertEquals(if (rule == Always) 1 else 0, requests)
                bucket.reset()
                result.load(Local)
                val expected = when (rule) {
                    Always -> 2
                    IfUnavailable -> 1
                    Skip -> 0
                }
                assertEquals(expected, requests)
                assertEquals(rule != Skip, result.isLoaded)
            }
        }
    }
}
