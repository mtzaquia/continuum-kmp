package com.mtzaquia.continuum

import kotlinx.coroutines.*
import kotlinx.coroutines.flow.*
import kotlin.test.*

class PartitionedTest {
    @Test fun independentCapabilitiesShareEachPartitionWithoutSharingAcrossKeys() = scenario {
        val options = Partitioned { _: String ->
            Bucket(remote = RemoteSource.snapshot { false }) { flag: Boolean ->
                MutationPlan.update { Availability.Available(flag) }
            }
        }
        val readers: Partitioned<String, Source<Boolean>> = options
        val refreshers: Partitioned<String, RemoteLoading> = options
        val editors: Partitioned<String, Mutating<Boolean>> = options
        val loader = refreshers["A"]
        val editor = editors["A"]
        assertSame<Any>(loader, editor)
        loader.load(LoadPolicy.Remote)
        assertFalse(readers["A"].value.get())
        editor.mutate(true)
        loader.load(LoadPolicy.Local)
        assertTrue(readers["A"].value.get())
        assertFalse(readers["B"].isLoaded)
    }

    @Test fun concurrentLookupsCreateOneBucketPerKey() = scenario {
        val creations = MutableStateFlow(0)
        val profiles = Partitioned { key: String ->
            creations.update { it + 1 }
            Bucket(LocalSource.memory(key))
        }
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
