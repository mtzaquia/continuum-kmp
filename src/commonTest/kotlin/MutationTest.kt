package com.mtzaquia.continuum

import com.mtzaquia.continuum.Availability.*
import kotlinx.coroutines.*
import kotlin.test.*
import kotlin.time.Duration.Companion.seconds
import kotlin.time.TestTimeSource

class MutationTest {
    @Test fun nullableValueEditsPreserveAvailableNullAndOnlyDefaultAfterReset() = scenario {
        val bucket = Bucket(LocalSource.memory<String?>("before")) { value: String? ->
            MutationPlan.updateValue { value }
        }
        bucket.mutate(null)
        assertTrue(bucket.isLoaded)
        assertNull(bucket.value.getOrNull())
        assertNull(bucket.value.getOrElse { error("Already loaded") })
        bucket.reset()
        assertEquals("absent", bucket.value.getOrElse { "absent" })
        assertNull(bucket.value.getOrNull())
    }

    @Test fun valueEditsAcceptNullableConfirmationAndRollBackRejections() = scenario {
        val bucket = Bucket(LocalSource.memory<String?>("before")) { edit: String ->
            MutationPlan.updateValue({ edit }) {
                if (edit == "fail") error("rejected")
                RemoteOutcome.Updated(null)
            }
        }
        bucket.mutate("submitted")
        assertEquals(Available(null), bucket.value)
        assertFailsWith<IllegalStateException> { bucket.mutate("fail") }
        assertEquals(Available(null), bucket.value)
        assertNull(bucket.error)
    }

    @Test fun rejectedEditRestoresSeparateStoredAndPublishedValues() = scenario {
        var disk: Availability<Int> = Available(1)
        val writes = mutableListOf<Availability<Int>>()
        val bucket = Bucket(
            local = LocalSource.read({ disk }) { writes += it.payload; disk = it.payload; it.payload },
            remote = RemoteSource.snapshot<Int> { error("load failed") },
            mutate = { value: Int -> MutationPlan.update({ Available(value) }) { error("rejected") } },
        )
        bucket.load()
        bucket.load(LoadPolicy.Remote)
        val error = assertNotNull(bucket.error)
        disk = Available(2)
        assertEquals("rejected", assertFails { bucket.mutate(3) }.message)
        assertEquals(1, bucket.value.get())
        assertSame(error, bucket.error)
        assertEquals(2, disk.get())
        assertEquals(listOf<Availability<Int>>(Available(3), Available(2)), writes)
    }

    @Test fun failedOptimisticWriteDoesNotRunEndpointOrCompensate() = scenario {
        var writes = 0
        var sent = false
        val bucket = Bucket(
            local = LocalSource.read({ Available(1) }) { writes++; error("read only") },
            mutate = { value: Int -> MutationPlan.update({ Available(value) }) {
                sent = true
                RemoteOutcome.Acknowledged
            } },
        )
        bucket.load()
        assertFails { bucket.mutate(2) }
        assertFalse(sent)
        assertEquals(1, writes)
        assertEquals(1, bucket.value.get())
        assertNull(bucket.error)
    }

    @Test fun storeCancellationAfterConfirmationIsPersistenceFailure() = scenario {
        val bucket = Bucket(
            local = LocalSource.read({ Available(1) }) { throw CancellationException("store") },
            mutate = { value: Int -> MutationPlan.remote({ value }) { _, v ->
                MutationApplication.Update(Available(v))
            } },
        )
        bucket.load()
        val result = assertIs<MutationResult.CompletedWithPersistenceFailure>(bucket.mutate(5))
        assertIs<CancellationException>(result.error)
        assertNull(bucket.error)
        bucket.load(LoadPolicy.Local)
        assertEquals(5, bucket.value.get())
    }

    @Test fun cancellingConfirmedWriteKeepsTheServerValue() = scenario {
        val started = CompletableDeferred<Unit>()
        val bucket = Bucket(
            local = LocalSource.read({ Available(1) }) { started.complete(Unit); awaitCancellation() },
            mutate = { value: Int -> MutationPlan.remote({ value }) { _, v ->
                MutationApplication.Update(Available(v))
            } },
        )
        bucket.load()
        val edit = async { bucket.mutate(5) }
        started.await()
        edit.cancel()
        assertFailsWith<CancellationException> { edit.await() }
        bucket.load(LoadPolicy.Local)
        assertEquals(5, bucket.value.get())
        assertNull(bucket.error)
    }

    @Test fun remoteItemAppliesToCurrentSnapshotAndCanDeclineEdits() = scenario {
        val seed = IdentifiedList(listOf(1, 2)) { it }
        val bucket = Bucket(LocalSource.memory(seed)) { id: Int ->
            MutationPlan.remoteItem(id, { 10 }) { item, delta ->
                if (item == 2) MutationApplication.NoChange else MutationApplication.Update(item + delta)
            }
        }
        bucket.mutate(1)
        bucket.mutate(2)
        assertEquals(listOf(11, 2), bucket.value.get().ids)
    }

    @Test fun confirmedClearSurvivesFailedWriteAndAutomaticLoad() = scenario {
        var reads = 0
        val bucket = Bucket(
            local = LocalSource.read({ reads++; Available(1) }) { error("store") },
            mutate = { _: Unit -> MutationPlan.remote({ Unit }) { _, _ ->
                MutationApplication.Update(Unavailable)
            } },
        )
        bucket.load()
        assertIs<MutationResult.CompletedWithPersistenceFailure>(bucket.mutate(Unit))
        bucket.load()
        assertFalse(bucket.isLoaded)
        assertEquals(1, reads)
    }

    @Test fun replacementAfterClearInheritsCursorAndOriginalValidationTime() = scenario {
        val time = TestTimeSource()
        var loads = 0
        val bucket = Bucket(
            remote = RemoteSource.initial(
                staleAfter = 10.seconds,
                first = { Page(listOf(++loads), 2) },
                next = { Page(listOf(it), null) },
            ),
            mutate = { v: Int -> MutationPlan.update({ Unavailable }) { RemoteOutcome.Updated(Available(listOf(v))) } },
        )
        bucket.clock = time
        bucket.load()
        time += 9.seconds
        bucket.mutate(4)
        bucket.load()
        assertEquals(1, loads)
        bucket.loadNext()
        assertEquals(listOf(4, 2), bucket.value.get())
        time += 1.seconds
        bucket.load()
        assertEquals(2, loads)
    }

    @Test fun identifiedEditFollowsChangedIdAndResolvesCollision() = scenario {
        data class Item(val id: Int, val label: String)
        val seed = IdentifiedList(listOf(Item(1, "a"), Item(2, "b"), Item(3, "c")), Item::id)
        var calls = 0
        val bucket = Bucket(
            local = LocalSource.memory(seed),
            mutate = { key: Int -> MutationPlan.updateItem(key, { it.copy(id = 4) }) {
                calls++
                RemoteOutcome.Updated(Item(3, "server"))
            } },
        )
        bucket.mutate(1)
        assertEquals(listOf(2, 3), bucket.value.get().ids)
        assertEquals("server", bucket[3].get().label)
        bucket.mutate(42)
        assertEquals(2, calls)
        assertEquals(2, bucket.value.get().size)
    }

    @Test fun cancelledEditRollsBackBeforeNextAndAcknowledgementKeepsCanonicalValue() = scenario {
        var disk: Availability<Int> = Available(1)
        val started = CompletableDeferred<Unit>()
        val bucket = Bucket(
            local = LocalSource.read({ disk }) { proposed ->
                proposed.payload.map { if (it == 2) 20 else it }.also { disk = it }
            },
            mutate = { delta: Int -> MutationPlan.update({ Available(it + delta) }) {
                if (delta == 4) {
                    started.complete(Unit)
                    awaitCancellation()
                }
                RemoteOutcome.Acknowledged
            } },
        )
        bucket.load()
        val first = launch { bucket.mutate(4) }
        started.await()
        assertEquals(5, bucket.value.get())
        val second = async(start = CoroutineStart.UNDISPATCHED) { bucket.mutate(1) }
        first.cancelAndJoin()
        assertEquals(MutationResult.Completed, second.await())
        assertEquals(20, bucket.value.get())
        assertEquals(20, disk.get())
    }

    @Test fun endpointWithoutSnapshotDoesNotInventOne() = scenario {
        var calls = 0
        val bucket = Bucket<Int, String> { op ->
            when (op) {
                "standalone" -> MutationPlan.remote { calls++ }
                "update" -> MutationPlan.update({ Available(2) }) { calls++; RemoteOutcome.Updated(Available(3)) }
                else -> MutationPlan.noChange()
            }
        }
        bucket.mutate("standalone")
        bucket.mutate("update")
        bucket.mutate("ignore")
        assertEquals(2, calls)
        assertFalse(bucket.isLoaded)
    }
}
