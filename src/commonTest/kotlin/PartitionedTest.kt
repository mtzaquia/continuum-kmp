package com.mtzaquia.continuum

import kotlinx.coroutines.*
import kotlinx.coroutines.flow.*
import kotlin.test.*

class PartitionedTest {
    @Test fun independentCapabilitiesShareEachPartitionWithoutSharingAcrossKeys() = bucketScenario {
        val options = Partitioned { _: String ->
            Bucket(remote = RemoteSource.snapshot { false }) {
                updateValue { _, flag: Boolean -> flag }
            }
        }.tested(::Mapped)
        val readers: Partitioned<String, Source<Boolean>> = options
        val refreshers: Partitioned<String, RemoteLoading> = options
        val editors: Partitioned<String, Mutating<Mutation<Boolean, Unit>>> = options
        val resetters: Partitioned<String, Resetting> = options
        val loader = refreshers["A"]
        val editor = editors["A"]
        assertSame<Any>(loader, editor)
        loader.load(LoadPolicy.Remote)
        assertFalse(readers["A"].value.get())
        editor.mutations(true)
        loader.load(LoadPolicy.Local)
        assertTrue(readers["A"].value.get())
        loader.markStale()
        assertTrue(readers["A"].value.get())
        readers["A"].load()
        assertFalse(readers["A"].value.get())
        assertFalse(readers["B"].isLoaded)
        resetters["A"].reset()
        assertFalse(readers["A"].isLoaded)
        loader.load(LoadPolicy.Remote)
        assertFalse(readers["A"].value.get())
    }

    @Test fun childCoroutinesCanRefreshDifferentPartitionsConcurrently() = bucketScenario {
        val started = List(2) { CompletableDeferred<Unit>() }
        val feeds = Partitioned { id: Int ->
            Bucket(remote = RemoteSource.snapshot {
                started[id].complete(Unit)
                started[1 - id].await()
                listOf(id)
            })
        }.tested(::Mapped)
        suspend fun <Feed> refresh(feed: Feed) where Feed : Source<List<Int>>, Feed : RemoteLoading {
            feed.load(LoadPolicy.Remote)
            assertEquals(listOf(0), feed.value.get())
        }
        val second: RemoteLoading = feeds[1]
        coroutineScope {
            launch(Dispatchers.Default) { refresh(feeds[0]) }
            launch(Dispatchers.Default) { second.load(LoadPolicy.Remote) }
        }
        assertEquals(listOf(1), feeds[1].value.get())
    }

    @Test fun concurrentLookupsCreateOneBucketPerKey() = bucketScenario {
        val creations = MutableStateFlow(0)
        val profiles = Partitioned { key: String ->
            creations.update { it + 1 }
            Bucket(LocalSource.memory(key))
        }.tested(::Mapped)
        val start = CompletableDeferred<Unit>()
        val readers = List(32) { async(Dispatchers.Default) { start.await(); profiles["a"] } }
        assertEquals(0, creations.value)
        start.complete(Unit)
        readers.awaitAll().forEach { assertSame(profiles["a"], it) }
        assertEquals(1, creations.value)
        assertNotSame(profiles["a"], profiles["b"])
        assertEquals(2, creations.value)
        profiles["a"].reset()
        assertFalse(profiles["a"].isLoaded)
        assertEquals("b", profiles["b"].value.get())
    }
}
