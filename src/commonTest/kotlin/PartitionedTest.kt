package com.mtzaquia.continuum

import kotlinx.coroutines.*
import kotlinx.coroutines.flow.*
import kotlin.test.*

class PartitionedTest {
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
