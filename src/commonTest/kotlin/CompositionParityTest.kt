package com.mtzaquia.continuum

import com.mtzaquia.continuum.Availability.*
import kotlinx.coroutines.*
import kotlinx.coroutines.flow.*
import kotlin.test.*

class CompositionParityTest {
    private class External<T>(
        initial: Update<T>,
        val request: suspend (CompositionLoadPolicy) -> Unit = {},
    ) {
        val snapshots = MutableStateFlow(initial)
        fun input() = Input(id = this, update = snapshots, load = request)
    }

    @Test fun changingIncidentalStateDoesNotReevaluateACachedInput() = scenario {
        val currency = MutableStateFlow("EUR")
        var suffix = "first"
        var calls = 0
        Composition(Input(currency)) { calls++; "$it $suffix" }.use {
            suffix = "second"
            it.load()
            assertEquals("EUR first", it.value.get())
            assertEquals(1, calls)
            currency.value = "GBP"
            it.load()
            assertEquals("GBP second", it.value.get())
            assertEquals(2, calls)
        }
    }

    @Test fun errorChangesRecomputeBothLevelsOnceEvenWithAnUnchangedValue() = scenario {
        val source = External(Update(Available(1)))
        var childCalls = 0
        var parentCalls = 0
        Composition(source.input()) { childCalls++; it }.use { child ->
            Composition(Input(child)) { parentCalls++; it }.use { parent ->
                val errors = listOf(IllegalStateException("a"), IllegalStateException("b"), null)
                for ((i, error) in errors.withIndex()) {
                    source.snapshots.value = Update(Available(1), error)
                    parent.load()
                    assertEquals(1, parent.value.get())
                    assertSame(error, (parent.error as? CompositionError)?.errors?.single())
                    assertEquals(i + 2, childCalls)
                    assertEquals(i + 2, parentCalls)
                }
            }
        }
    }

    @Test fun blockedInputStillPublishesAnUpdatedAggregate() = scenario {
        val missing = External(Update<Int>(error = IllegalStateException("missing")))
        val other = External(Update(Available(1)))
        Composition(missing.input(), other.input()) { a, b -> a + b }.use { result ->
            val updates = async(start = CoroutineStart.UNDISPATCHED) { result.updates.take(2).toList() }
            other.snapshots.value = Update(Available(1), IllegalStateException("second"))
            val latest = updates.await().last()
            assertFalse(latest.value.isAvailable)
            assertSame(result.error, latest.error)
            assertEquals(listOf("missing", "second"), assertIs<CompositionError>(latest.error).errors.map { it.message })
        }
    }

    @Test fun partitionRetryRetainsItsErrorUntilAnotherOutcomeArrives() = bucketScenario {
        for (seeded in listOf(false, true)) for (retryFails in listOf(false, true)) {
            val first = IllegalStateException("first")
            val started = CompletableDeferred<Unit>()
            val reply = CompletableDeferred<Unit>()
            var requests = 0
            val parts = Partitioned { _: String ->
                Bucket(
                    local = if (seeded) LocalSource.memory(1) else LocalSource.memory(),
                    remote = RemoteSource.snapshot {
                        if (++requests == 1) throw first
                        started.complete(Unit)
                        reply.await()
                        check(!retryFails) { "retry" }
                        2
                    },
                )
            }.tested(::Mapped)
            val bucket = parts["a"]
            Composition(Input(bucket)) { it }.use { result ->
                result.load(CompositionLoadPolicy.RemoteWhenAvailable)
                val firstOutcome = result.snapshots.value
                val updates = async(start = CoroutineStart.UNDISPATCHED) { result.updates.take(3).toList() }
                val retry = async { result.load(CompositionLoadPolicy.RemoteWhenAvailable) }
                started.await()
                assertEquals(firstOutcome, result.snapshots.value)
                assertEquals(seeded, result.isLoaded)
                assertSame(first, bucket.error)
                reply.complete(Unit)
                retry.await()
                if (retryFails) assertEquals("retry", result.error?.message)
                else assertEquals(Update(Available(2)), result.snapshots.value)
                bucket.reset()
                val observed = updates.await()
                assertEquals(firstOutcome, observed.first())
                assertFalse(observed[1].idle)
                assertTrue(observed.last().idle)
            }
        }
    }

    @Test fun sharedSessionReusesACompletedFailureAcrossBranches() = scenario {
        var calls = 0
        val source = External(Update<Int>(error = IllegalStateException("offline"))) { calls++ }
        Composition(source.input()) { it }.use { first ->
            Composition(source.input().optional()) { it ?: 0 }.use { later ->
                val session = LoadSession(CompositionLoadPolicy.Automatic)
                first.load(session)
                later.load(session)
                assertEquals(1, calls)
                assertEquals(0, later.value.get())
                assertNotNull(later.error)
                later.load(CompositionLoadPolicy.Local)
                assertEquals(2, calls)
            }
        }
    }

    @Test fun aChangeBetweenSiblingReadsNeverPublishesAMixedOutcome() = scenario {
        var version = 0
        var advance = false
        val first = Input({ Signal(Update(Available(version))) }, emptyFlow<Unit>(), {})
        val second = Input({
            if (advance) {
                advance = false
                version++
            }
            Signal(Update(Available(version)))
        }, emptyFlow<Unit>(), {})
        val seen = mutableListOf<Pair<Int, Int>>()
        Composition(first, second) { a, b -> (a to b).also { seen += it } }.use {
            advance = true
            it.load()
            assertEquals(1 to 1, it.value.get())
            assertEquals(listOf(0 to 0, 1 to 1), seen)
        }
    }

    @Test fun resetPrecedesSimultaneousSiblingFailureThroughNestedCompositions() = scenario {
        val changed = MutableStateFlow(false)
        val problem = IllegalStateException("permissions")
        val user = Input({ Signal(if (changed.value) Update() else Update(Available(1))) }, changed, {})
        val permission = Input({
            Signal(if (changed.value) Update(error = problem) else Update(Available(2)))
        }, changed, {})
        Composition(user, permission) { a, b -> a + b }.use { inner ->
            Composition(Input(inner)) { it * 2 }.use { parent ->
                val stream = async(start = CoroutineStart.UNDISPATCHED) { parent.updates.take(3).toList() }
                changed.value = true
                parent.load()
                val results = stream.await()
                assertEquals(6, results.first().value.get())
                assertTrue(results[1].idle)
                assertSame(problem, assertIs<CompositionError>(results.last().error).errors.single())
                assertEquals(parent.snapshots.value, parent.updates.first())
            }
        }
    }

    @Test fun optionalInputConsumesResetButPreservesItsError() = scenario {
        val source = External(Update<Int?>(Available(1)))
        val optional: Input<Int?> = source.input().optional()
        Composition(optional) { it ?: 0 }.use { parent ->
            val events = async(start = CoroutineStart.UNDISPATCHED) { parent.updates.take(3).toList() }
            source.snapshots.value = Update()
            parent.load()
            source.snapshots.value = Update(error = IllegalStateException("offline"))
            parent.load()
            val observed = events.await()
            assertEquals(listOf(1, 0, 0), observed.map { it.value.get() })
            assertEquals("offline", observed.last().error?.message)
        }
    }

    @Test fun sourceErrorsPrecedeTransformFailuresAndRecoverTogether() = scenario {
        for (ignore in listOf(false, true)) {
            val required = External(Update(Available(1), IllegalStateException("a")))
            val optional = External(Update<Int>(error = IllegalStateException("b")))
            val extra = optional.input().optional(ignoringErrors = ignore)
            Composition(required.input(), extra) { x, y -> x + checkNotNull(y) { "c" } }.use {
                val expected = if (ignore) listOf("a", "c") else listOf("a", "b", "c")
                assertEquals(expected, assertIs<CompositionError>(it.error).errors.map { e -> e.message })
                assertFalse(it.isLoaded)
                required.snapshots.value = Update(Available(1))
                optional.snapshots.value = Update(Available(2))
                it.load()
                assertEquals(Update(Available(3)), it.snapshots.value)
            }
        }
    }

    @Test fun ignoringAChildFiltersItsEntireErrorListBeforeParentMapping() = scenario {
        fun failed(name: String) = External(Update<Int>(error = IllegalStateException(name))).input()
        val first = failed("first")
        val second = failed("second")
        val third = failed("third")
        val mapped = IllegalStateException("child")
        Composition(first, second.optional(), mapFailures = { mapped }) { x, y -> x + (y ?: 0) }.use { child ->
            assertSame(mapped, child.error)
            for (ignore in listOf(false, true)) {
                val input = child.optional(ignoringErrors = ignore)
                Composition(input, third.optional(), mapFailures = { failures ->
                    IllegalStateException(failures.joinToString { it.message.orEmpty() })
                }) { a, b -> (a ?: 0) + (b ?: 0) }.use { parent ->
                    val expected = if (ignore) "third" else "first, second, third"
                    assertEquals(expected, parent.updates.first().error?.message)
                    assertEquals(0, parent.value.get())
                }
            }
        }
    }

    @Test fun ignoredInitialFailureStillAllowsConditionalRetriesResetAndKeyChanges() = bucketScenario {
        val generation = MutableStateFlow(0)
        var calls = 0
        val remote = RemoteSource.snapshot<Int?> {
            if (++calls == 1) error("offline")
            if (calls == 3) null else 7
        }
        Bucket(remote, invalidationKey = generation).use { owner ->
            val bucket = owner.tested(::Mapped)
            val input: Input<Int?> = Input(bucket, LoadForwarding.IfUnavailable).optional(ignoringErrors = true)
            Composition(input, mapFailures = { fail("Unexpected errors: $it") }) { it ?: -1 }.use { result ->
                result.load()
                assertEquals("offline", bucket.error?.message)
                assertEquals(Update(Available(-1)), result.updates.first())
                result.load()
                assertNull(bucket.error)
                assertEquals(Update(Available(7)), result.snapshots.value)
                result.load(CompositionLoadPolicy.RemoteWhenAvailable)
                assertEquals(2, calls)

                generation.value++
                assertEquals(Update(Available(-1)), result.snapshots.value)
                result.load()
                assertEquals(Available(null), bucket.value)
                result.load(CompositionLoadPolicy.RemoteWhenAvailable)
                assertEquals(3, calls)
                bucket.reset()
                result.load()
                assertEquals(4, calls)
                assertEquals(Update(Available(7)), result.snapshots.value)
            }
        }
    }

    @Test fun ignoredRefreshFailureKeepsTheValueAndOtherPathsStillReportTheError() = bucketScenario {
        var calls = 0
        val remote = RemoteSource.snapshot {
            if (++calls == 1) error("offline")
            9
        }
        val bucket = Bucket(remote, LocalSource.memory(7)).tested(::Mapped)
        Composition(bucket.optional(ignoringErrors = true)) { it ?: -1 }.use { quiet ->
            Composition(quiet, bucket.optional()) { a, b -> a + (b ?: 0) }.use { parent ->
                parent.load(CompositionLoadPolicy.RemoteWhenAvailable)
                assertEquals(1, calls)
                assertEquals(Update(Available(7)), quiet.updates.first())
                assertEquals(14, parent.value.get())
                assertSame(assertNotNull(bucket.error), assertIs<CompositionError>(parent.error).errors.single())
                bucket.load(LoadPolicy.Remote)
                quiet.snapshots.first { it == Update(Available(9)) }
                parent.snapshots.first { it == Update(Available(18)) }
            }
        }
    }

    @Test fun graphUsesSelectedPolicyOnceAcrossSharedInputsAndPartitions() = bucketScenario {
        for (policy in CompositionLoadPolicy.entries) {
            var calls = 0
            val parts = Partitioned { key: String ->
                Bucket(local = LocalSource.read({ Available("local$key") }) { it.payload },
                    remote = RemoteSource.snapshot { calls++; "remote$key" })
            }.tested(::Mapped)
            val local = Bucket(LocalSource.read({ Available(1) }) { it.payload }).tested(::Mapped)
            val bucket = parts["a"]
            Composition(Input(bucket)) { it }.use { child ->
                Composition(Input(local), Input(bucket).optional(), Input(child)) { a, b, c -> "$a/$b/$c" }.use {
                    it.load(policy)
                    val force = policy == CompositionLoadPolicy.RemoteWhenAvailable
                    assertEquals(if (force) "1/remotea/remotea" else "1/locala/locala", it.value.get())
                    assertEquals(if (force) 1 else 0, calls)
                    assertFalse(parts["b"].isLoaded)
                }
            }
        }
    }

    @Test fun overlappingLoadsTrackProgressUntilBothSettle() = scenario {
        val release = CompletableDeferred<Unit>()
        val entered = CompletableDeferred<Unit>()
        val source = External(Update(Available(1))) {
            if (it == CompositionLoadPolicy.Automatic) { entered.complete(Unit); release.await() }
        }
        Composition(source.input()) { it }.use { result ->
            val states = async(start = CoroutineStart.UNDISPATCHED) { result.loading.take(3).toList() }
            val load = async { result.load() }
            entered.await()
            result.load(CompositionLoadPolicy.Local)
            assertTrue(result.isLoading)
            release.complete(Unit)
            load.await()
            assertFalse(result.isLoading)
            assertEquals(listOf(false, true, false), states.await())
        }
    }

    @Test fun cancellingGraphCancelsSharedExternalLoadOnce() = scenario {
        var calls = 0
        val entered = CompletableDeferred<Unit>()
        val stopped = CompletableDeferred<Unit>()
        val source = External(Update(Available(2))) {
            calls++
            entered.complete(Unit)
            try { awaitCancellation() } finally { stopped.complete(Unit) }
        }
        Composition(source.input()) { it }.use { child ->
            Composition(Input(child), Input(child)) { a, b -> a + b }.use { parent ->
                val load = launch { parent.load() }
                entered.await()
                load.cancelAndJoin()
                stopped.await()
                assertFalse(parent.isLoading || child.isLoading)
                assertEquals(1, calls)
                assertEquals(Update(Available(4)), parent.snapshots.value)
            }
        }
    }

    @Test fun cancellingGraphLeavesSharedBucketFetchRunning() = bucketScenario {
        val reply = CompletableDeferred<Int>()
        val started = CompletableDeferred<Unit>()
        val bucket = Bucket(remote = RemoteSource.snapshot { started.complete(Unit); reply.await() }).tested(::Mapped)
        Composition(Input(bucket)) { it }.use { result ->
            val load = launch { result.load() }
            started.await()
            try {
                load.cancelAndJoin()
                assertFalse(result.isLoading)
                assertTrue(bucket.isLoading)
            } finally { reply.complete(4) }
            result.snapshots.first { it.value == Available(4) }
            assertFalse(result.isLoading)
        }
    }

    @Test fun closingCompositionReleasesStateFlowObservation() = scenario {
        val state = MutableStateFlow(1)
        val composition = Composition(Input(state)) { it }
        state.subscriptionCount.first { it == 1 }
        composition.close()
        state.subscriptionCount.first { it == 0 }
        state.value = 2
        assertEquals(1, composition.value.get())
    }
}
