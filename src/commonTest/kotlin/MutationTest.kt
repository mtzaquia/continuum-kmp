package com.mtzaquia.continuum

import com.mtzaquia.continuum.Availability.*
import kotlinx.coroutines.*
import kotlin.test.*
import kotlin.time.Duration.Companion.seconds
import kotlin.time.TestTimeSource

class MutationTest {
    @Test fun nullableValueEditsPreserveAvailableNullAndOnlyDefaultAfterReset() = bucketScenario {
        val bucket = Bucket(LocalSource.memory<String?>("before")) {
            updateValue { _, value: String? -> value }
        }.tested(::Mapped)
        bucket.mutations(null)
        assertTrue(bucket.isLoaded)
        assertNull(bucket.value.getOrNull())
        assertNull(bucket.value.getOrElse { error("Already loaded") })
        bucket.reset()
        assertEquals("absent", bucket.value.getOrElse { "absent" })
        assertNull(bucket.value.getOrNull())
    }

    @Test fun valueEditsAcceptNullableConfirmationAndRollBackRejections() = bucketScenario {
        val bucket = Bucket(RemoteSource.snapshot<String?> { null }, LocalSource.memory("before")) {
            updateValue({ _, edit: String -> edit }) { edit ->
                if (edit == "fail") error("rejected")
                MutationConfirmation.updated(null)
            }
        }.tested(::Mapped)
        bucket.mutations("submitted")
        assertEquals(Available(null), bucket.value)
        assertFailsWith<IllegalStateException> { bucket.mutations("fail") }
        assertEquals(Available(null), bucket.value)
        assertNull(bucket.error)
    }

    @Test fun rejectedEditRestoresSeparateStoredAndPublishedValues() = bucketScenario {
        var disk: Availability<Int> = Available(1)
        val writes = mutableListOf<Availability<Int>>()
        val bucket = Bucket(
            local = LocalSource.read({ disk }) { writes += it.payload; disk = it.payload; it.payload },
            remote = RemoteSource.snapshot<Int> { error("load failed") },
            mutations = { updateValue<Int, Unit>({ _, value -> value }) { error("rejected") } },
        ).tested(::Mapped)
        bucket.load()
        bucket.load(LoadPolicy.Remote)
        val error = assertNotNull(bucket.error)
        disk = Available(2)
        assertEquals("rejected", assertFails { bucket.mutations(3) }.message)
        assertEquals(1, bucket.value.get())
        assertSame(error, bucket.error)
        assertEquals(2, disk.get())
        assertEquals(listOf<Availability<Int>>(Available(3), Available(2)), writes)
    }

    @Test fun failedOptimisticWriteDoesNotRunEndpointOrCompensate() = bucketScenario {
        var writes = 0
        var sent = false
        val bucket = Bucket(
            remote = RemoteSource.snapshot { 1 },
            local = LocalSource.read({ Available(1) }) { writes++; error("read only") },
            mutations = { updateValue({ _, value: Int -> value }) {
                sent = true
                MutationConfirmation.Acknowledged
            } },
        ).tested(::Mapped)
        bucket.load()
        assertFails { bucket.mutations(2) }
        assertFalse(sent)
        assertEquals(1, writes)
        assertEquals(1, bucket.value.get())
        assertNull(bucket.error)
    }

    @Test fun storeCancellationPreservesOutputAndRequiresValidation() = bucketScenario {
        val bucket = Bucket(
            remote = RemoteSource.snapshot { 1 },
            local = LocalSource.read({ Available(1) }) {
                if (it.payload == Available(5)) throw CancellationException("store")
                it.payload
            },
            mutations = { updateValue({ old, _: Int -> old }) { MutationConfirmation.updated(it) } },
        ).tested(::Mapped)
        bucket.load()
        val result = bucket.mutations(5)
        assertEquals(5, result)
        assertNull(bucket.error)
        bucket.load(LoadPolicy.Local)
        assertEquals(5, bucket.value.get())
        bucket.load()
        assertEquals(1, bucket.value.get())
    }

    @Test fun cancellingConfirmedWriteKeepsTheServerValue() = bucketScenario {
        val started = CompletableDeferred<Unit>()
        val bucket = Bucket(
            remote = RemoteSource.snapshot { 1 },
            local = LocalSource.read({ Available(1) }) {
                if (it.payload == Available(5)) { started.complete(Unit); awaitCancellation() }
                it.payload
            },
            mutations = { updateValue({ old, _: Int -> old }) { MutationConfirmation.updated(it) } },
        ).tested(::Mapped)
        bucket.load()
        val edit = async { bucket.mutations(5) }
        started.await()
        edit.cancel()
        assertFailsWith<CancellationException> { edit.await() }
        bucket.load(LoadPolicy.Local)
        assertEquals(5, bucket.value.get())
        assertNull(bucket.error)
    }

    @Test fun failedConfirmationValidatesWithoutRepeatingTheEndpointOrReadingOlderStorage() = bucketScenario {
        for (confirmation in listOf(Available(7), Unavailable)) {
            var disk: Availability<Int> = Available(9)
            var failWrites = false
            var endpoints = 0
            var loads = 0
            var reads = 0
            val bucket = Bucket(
                remote = RemoteSource.snapshot { ++loads },
                local = LocalSource.read({ reads++; disk }) {
                    check(!failWrites)
                    disk = it.payload
                    disk
                },
            ) {
                update({ _, _: Unit -> Available(8) }) {
                    endpoints++
                    failWrites = true
                    MutationConfirmation.updated(confirmation, returning = "receipt")
                }
            }.tested(::Mapped)
            bucket.load()
            val receipt: String = bucket.mutations()
            assertEquals("receipt", receipt)
            assertEquals(confirmation, bucket.value)
            assertNull(bucket.error)
            assertEquals(Available(8), disk)
            bucket.load(LoadPolicy.Local)
            assertEquals(confirmation, bucket.value)
            assertEquals(0, loads)
            bucket.load()
            assertEquals(1, loads)
            assertNotNull(bucket.error)
            assertEquals(confirmation, bucket.value)
            failWrites = false
            bucket.load()
            assertEquals(Update(Available(2)), bucket.snapshots.value)
            assertEquals(Available(2), disk)
            bucket.load()
            assertEquals(3, reads) // Initial load, rollback checkpoint and explicit read.
            assertEquals(2, loads)
            assertEquals(1, endpoints)
        }
    }

    @Test fun replacementAfterClearInheritsCursorAndOriginalValidationTime() = bucketScenario {
        val time = TestTimeSource()
        var loads = 0
        val original = Bucket(
            remote = RemoteSource.initial(
                staleAfter = 10.seconds,
                first = { Page(listOf(++loads), 2) },
                next = { Page(listOf(it), null) },
            ),
            mutations = { update({ _, _: Int -> Unavailable }) { v -> MutationConfirmation.updated(Available(listOf(v))) } },
        )
        val bucket = original.tested(::Mapped)
        original.clock = time
        bucket.load()
        time += 9.seconds
        bucket.mutations(4)
        bucket.load()
        assertEquals(1, loads)
        bucket.loadNext()
        assertEquals(listOf(4, 2), bucket.value.get())
        time += 1.seconds
        bucket.load()
        assertEquals(2, loads)
    }

    @Test fun identifiedEditFollowsChangedIdAndResolvesCollision() = bucketScenario {
        data class Item(val id: Int, val label: String)
        val seed = IdentifiedList(listOf(Item(1, "a"), Item(2, "b"), Item(3, "c")), Item::id)
        var calls = 0
        val bucket = Bucket(
            remote = RemoteSource.snapshot { seed },
            local = LocalSource.memory(seed),
            mutations = { updateItem({ id: Int -> id }, { item, _ -> item.copy(id = 4) }) {
                calls++
                MutationConfirmation.updated(Item(3, "server"))
            } },
        ).tested(::Mapped)
        bucket.mutations(1)
        assertEquals(listOf(2, 3), bucket.value.get().ids)
        assertEquals("server", bucket[3].get().label)
        assertEquals(Item(3, "server"), bucket.mutations(42))
        assertEquals(2, calls)
        assertEquals(2, bucket.value.get().size)
    }

    @Test fun cancelledEditRollsBackBeforeNextAndAcknowledgementKeepsCanonicalValue() = bucketScenario {
        var disk: Availability<Int> = Available(1)
        val started = CompletableDeferred<Unit>()
        val bucket = Bucket(
            remote = RemoteSource.snapshot { 1 },
            local = LocalSource.read({ disk }) { proposed ->
                proposed.payload.map { if (it == 2) 20 else it }.also { disk = it }
            },
            mutations = { updateValue({ old, delta: Int -> old + delta }) { delta ->
                if (delta == 4) {
                    started.complete(Unit)
                    awaitCancellation()
                }
                MutationConfirmation.Acknowledged
            } },
        ).tested(::Mapped)
        bucket.load()
        val first = launch { bucket.mutations(4) }
        started.await()
        assertEquals(5, bucket.value.get())
        val second = async(start = CoroutineStart.UNDISPATCHED) { bucket.mutations(1) }
        first.cancelAndJoin()
        assertEquals(Unit, second.await())
        assertEquals(20, bucket.value.get())
        assertEquals(20, disk.get())
    }

    @Test fun missingSnapshotSkipsEditAndStillReturnsConfirmationOutput() = bucketScenario {
        val bucket = Bucket(RemoteSource.snapshot { 1 }) {
            updateValue({ _, _: Unit -> error("no local value") }) {
                MutationConfirmation.updated(3, returning = "receipt")
            }
        }.tested(::Mapped)
        assertEquals("receipt", bucket.mutations())
        assertFalse(bucket.isLoaded)
    }
}
