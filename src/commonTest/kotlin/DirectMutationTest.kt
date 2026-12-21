package com.mtzaquia.continuum

import kotlinx.coroutines.*
import kotlin.test.*

class DirectMutationTest {
    private class Edits(scope: MutationScope<Int>) {
        val add by scope.updateValue { n, delta: Int -> n + delta }
        val reset by scope.updateValue<Unit> { n, _ -> n + 1 }
    }

    private val Mutating<Edits>.add get() = mutation(Edits::add)
    private val Mutating<Edits>.reset get() = mutation(Edits::reset)

    private class Editor(bucket: Mutating<Edits>) : Mutating<Edits> by bucket

    @Test fun readOnlyOwnersAndViewsKeepLocalLoadingWithoutEdits() = scenario {
        val owner = Bucket(LocalSource.memory(true))
        val view = Mapped(owner) { if (it) "On" else "Off" }
        for (source in listOf<LocalLoading>(owner, view)) {
            assertFalse(source is Mutating<*>)
            assertFalse(source is RemoteLoading)
            source.load(LoadPolicy.Local)
        }
        assertEquals("On", view.value.get())
    }

    @Test fun resetMemberWinsWhileTheCapabilityCanStillSelectTheEdit() = bucketScenario {
        val bucket = Bucket(LocalSource.memory(0), mutations = ::Edits).tested(::Mapped)
        val editor: Mutating<Edits> = bucket
        editor.reset()
        assertEquals(1, bucket.value.get())
        bucket.mutation(Edits::reset)()
        assertEquals(2, bucket.value.get())
        bucket.reset()
        assertFalse(bucket.isLoaded)
    }

    @Test fun oneBindingServesOwnersMappedPartitionsAndDelegatingEditors() = scenario {
        val buckets = Partitioned { key: Int ->
            Bucket(RemoteSource.snapshot { key }, mutations = ::Edits)
        }
        val labels = Mapped(buckets) { "count=$it" }
        val bucket = buckets[1]
        val view = labels[1]
        val editor = Editor(view)
        fun bind(target: Mutating<Edits>) = target.add
        val saved = withContext(Dispatchers.Default) {
            val direct = bucket.add
            assertSame(direct, view.add)
            assertSame(direct, bind(editor))
            direct
        }
        assertFalse(bucket.isLoaded)
        view.load()
        bucket.add(1)
        assertEquals("count=2", view.value.get())
        labels[1].add(2)
        assertEquals(4, bucket.value.get())
        view.reset()
        view.load()
        saved(5)
        assertEquals("count=6", view.value.get())
        assertFalse(labels[2].isLoaded)
    }

    @Test fun directAndForwardedCallsWaitForTheSameQueue() = scenario {
        val writing = CompletableDeferred<Unit>()
        val release = CompletableDeferred<Unit>()
        val writes = mutableListOf<Int>()
        val bucket = Bucket(LocalSource.read({ Availability.Available(0) }) { change ->
            writes += change.payload.get()
            writing.complete(Unit)
            release.await()
            change.payload
        }, mutations = ::Edits)
        val mapped = Mapped(bucket, Int::toString)
        val editor: Mutating<Edits> = Editor(mapped)
        bucket.load()
        val first = async { bucket.add(2) }
        writing.await()
        val next = async(start = CoroutineStart.UNDISPATCHED) { editor.add(3) }
        assertFalse(next.isCompleted)
        assertEquals("2", mapped.value.get())
        release.complete(Unit)
        awaitAll(first, next)
        assertEquals(listOf(2, 5), writes)
        assertEquals("5", mapped.value.get())
    }
}
