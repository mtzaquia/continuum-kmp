package com.mtzaquia.continuum

import com.mtzaquia.continuum.Availability.*
import kotlinx.atomicfu.atomic
import kotlinx.coroutines.*
import kotlinx.coroutines.flow.*
import kotlin.test.*
import kotlin.time.Duration

class MappedTest {
    private class Model(val id: Int)

    @Test fun availableNullIsMappedAndResetKeepsBothStreamsAlive() = scenario {
        val base = Bucket(LocalSource.memory<Int?>(null)) { updateValue { _, n: Int? -> n } }
        var calls = 0
        val mapped = Mapped(base) { calls++; it?.toString() }
        assertTrue(mapped.isLoaded)
        assertNull(mapped.error)
        assertEquals(0, calls)
        assertEquals(Available(null), mapped.value)
        val states = mutableListOf<Update<String?>>()
        val observer = launch(Dispatchers.Unconfined) { mapped.snapshots.collect { states += it } }
        val events = async(start = CoroutineStart.UNDISPATCHED) { mapped.updates.take(3).toList() }
        mapped.mutations(2)
        assertEquals(Available("2"), mapped.value)
        base.reset()
        observer.cancelAndJoin()
        assertEquals(listOf(Update(Available(null)), Update(Available("2")), Update()), states)
        assertEquals(states, events.await())
        assertEquals(2, calls)
        assertFalse(mapped.isLoaded)
    }

    @Test fun concurrentReadersShareOneConversionAndEqualReplacementsInvalidateIt() = scenario {
        val base = Bucket(LocalSource.memory(1)) { updateValue { _, n: Int -> n } }
        val calls = atomic(0)
        val mapped = Mapped(base) { calls.incrementAndGet(); Model(it) }
        val readers = List(24) { i ->
            async(Dispatchers.Default) {
                when (i % 3) {
                    0 -> mapped.value.get()
                    1 -> mapped.snapshots.first().value.get()
                    else -> mapped.updates.first().value.get()
                }
            }
        }.awaitAll()
        readers.forEach { assertSame(readers.first(), it) }
        assertEquals(1, calls.value)
        val observed = mutableListOf<Model>()
        val observer = launch(Dispatchers.Unconfined) {
            mapped.snapshots.collect {
                assertSame(it.value.get(), mapped.value.get())
                observed += it.value.get()
            }
        }
        base.mutations(1)
        observer.cancelAndJoin()
        assertEquals(2, calls.value)
        assertNotSame(readers.first(), observed.last())
        assertSame(mapped.value.get(), observed.last())
        assertEquals(2, observed.size)
    }

    @Test fun equalStoredRecordRefreshesReadsWithoutPublishingANewWrapper() = scenario {
        data class Record(val id: Int)
        class Wrapper(val record: Record)
        val optimistic = Record(2)
        val stored = Record(2)
        val writing = CompletableDeferred<Unit>()
        val finish = CompletableDeferred<Unit>()
        val base = Bucket(LocalSource.read({ Available(Record(1)) }) {
            writing.complete(Unit)
            finish.await()
            Available(stored)
        }) { updateValue { _, record: Record -> record } }
        val mapped = Mapped(base, ::Wrapper)
        mapped.load()
        val edit = launch { mapped.mutations(optimistic) }
        writing.await()
        val proposed = mapped.value.get()
        assertSame(optimistic, proposed.record)
        val observers = listOf(mapped.snapshots, mapped.updates).map { stream ->
            val seen = mutableListOf<Wrapper>()
            val job = launch(Dispatchers.Unconfined) { stream.collect { seen += it.value.get() } }
            job to seen
        }
        finish.complete(Unit)
        edit.join()
        val saved = mapped.value.get()
        assertSame(stored, saved.record)
        assertSame(saved, mapped.updates.first().value.get())
        assertSame(saved, mapped.snapshots.first().value.get())
        for ((job, seen) in observers) {
            job.cancelAndJoin()
            assertEquals(listOf(proposed), seen)
        }
    }

    @Test fun slowCollectorsUseTheSameResultsWithoutReplacingTheCurrentCache() = scenario {
        val base = Bucket(LocalSource.memory(1)) { updateValue { _, n: Int -> n } }
        val mapped = Mapped(base, ::Model)
        val resume = CompletableDeferred<Unit>()
        val events = async(start = CoroutineStart.UNDISPATCHED) {
            mapped.updates.onEach { resume.await() }.take(3).toList()
        }
        val expected = mutableListOf(mapped.value.get())
        for (n in 2..3) {
            base.mutations(n)
            expected += mapped.value.get()
        }
        resume.complete(Unit)
        events.await().forEachIndexed { index, event -> assertSame(expected[index], event.value.get()) }
        assertSame(expected.last(), mapped.value.get())
    }

    @Test fun partitionedViewsCreateAndCacheIndependently() = scenario {
        val keys = mutableListOf<Int>()
        val buckets = Partitioned { id: Int ->
            keys += id
            Bucket(LocalSource.memory(id)) { updateValue { _, other: Int -> other } }
        }
        val calls = mutableListOf<Int>()
        val mapped = Mapped(buckets) { calls += it; Model(it) }
        assertTrue(keys.isEmpty())
        val first = mapped[1]
        assertSame(first, mapped[1])
        assertEquals(listOf(1), keys)
        assertTrue(calls.isEmpty())
        assertSame(first.value.get(), mapped[1].value.get())
        val second = mapped[2].value.get()
        first.reset()
        assertFalse(buckets[1].isLoaded)
        assertSame(second, mapped[2].value.get())
        mapped[2].mutations(3)
        assertEquals(3, buckets[2].value.get())
        assertEquals(3, mapped[2].value.get().id)
        assertEquals(listOf(1, 2, 3), calls)
    }

    @Test fun pagingRetriesKeepTheCursorAndConvertTheWholeMergedList() = scenario {
        var attempts = 0
        val base = Bucket(RemoteSource.initial(
            first = { Page(listOf(1), 2) },
            next = { check(++attempts > 1); Page(listOf(it)) },
        ))
        var calls = 0
        val mapped = Mapped(base) { calls++; IdentifiedList(it.map(::Model), Model::id) }
        mapped.load()
        val first = mapped[1].get()
        assertFailsWith<IllegalStateException> { mapped.loadNext() }
        assertSame(first, mapped[1].get())
        assertNull(mapped.error)
        assertTrue(mapped.pagination.hasNextPage)
        assertEquals(1, calls)
        mapped.loadNext()
        assertFalse(base.pagination.hasNextPage)
        assertEquals(listOf(1, 2), mapped.value.get().map(Model::id))
        assertEquals(2, calls)
    }

    @Test fun failedRefreshUpdatesErrorAndProgressWithoutDiscardingTheModel() = scenario {
        val started = CompletableDeferred<Unit>()
        val finish = CompletableDeferred<Unit>()
        val base = Bucket(RemoteSource.snapshot<Int> {
            started.complete(Unit)
            finish.await()
            error("failed")
        }, LocalSource.memory(1))
        val mapped = Mapped(base, ::Model)
        val first = mapped.value.get()
        val events = async(start = CoroutineStart.UNDISPATCHED) { mapped.updates.take(2).toList() }
        mapped.markStale()
        val load = launch { mapped.load() }
        started.await()
        assertTrue(mapped.isLoading)
        assertSame(first, mapped.value.get())
        finish.complete(Unit)
        load.join()
        assertFalse(mapped.isLoading)
        val update = events.await().last()
        assertSame(assertNotNull(base.error), mapped.error)
        assertSame(mapped.error, update.error)
        assertSame(first, update.value.get())
    }

    @Test fun compositionSharesLoadIdentityPolicyAndResetWithTheOriginal() = scenario {
        var loads = 0
        val base = Bucket(RemoteSource.snapshot(Duration.ZERO) { ++loads })
        val mapped = Mapped(base) { it * 10 }
        Composition(Input(mapped), Input(base)) { a, b -> a + b }.use { sum ->
            sum.load(CompositionLoadPolicy.Local)
            assertFalse(sum.isLoaded)
            assertEquals(0, loads)
            sum.load(CompositionLoadPolicy.RemoteWhenAvailable)
            assertEquals(11, sum.value.get())
            val events = async(start = CoroutineStart.UNDISPATCHED) { sum.updates.take(3).toList() }
            mapped.reset()
            sum.load()
            assertEquals(2, loads)
            assertEquals(listOf(Available(11), Unavailable, Available(22)), events.await().map { it.value })
        }
    }

    @Test fun endpointOutputIsIndependentOfTheMappedStoredValue() = scenario {
        val base = Bucket(RemoteSource.snapshot { 1 }) { remote { n: Int -> n + 1 } }
        val mapped = Mapped(base, ::Model)
        assertSame(base.mutations, mapped.mutations)
        val save = mapped.mutations.mapInput(Model::id).mapOutput(::Model)
        assertEquals(3, save(Model(2)).id)
        assertEquals(1, mapped.value.get().id)
    }

    @Test fun rejectedEditRollsBackBothViewsWithoutConvertingAnOutput() = scenario {
        val started = CompletableDeferred<Unit>()
        val finish = CompletableDeferred<Unit>()
        val base = Bucket(RemoteSource.snapshot { 1 }, LocalSource.memory(1)) {
            updateValue<Int, Int>({ _, n -> n }) {
                started.complete(Unit)
                finish.await()
                error("rejected")
            }
        }
        val mapped = Mapped(base) { it * 10 }
        var converted = false
        val edit = mapped.mutations.mapInput(String::length).mapOutput { converted = true }
        val result = async { runCatching { edit("ab") } }
        started.await()
        assertEquals(2, base.value.get())
        assertEquals(20, mapped.value.get())
        finish.complete(Unit)
        assertIs<IllegalStateException>(result.await().exceptionOrNull())
        assertFalse(converted)
        assertEquals(1, base.value.get())
        assertEquals(10, mapped.value.get())
    }
}
