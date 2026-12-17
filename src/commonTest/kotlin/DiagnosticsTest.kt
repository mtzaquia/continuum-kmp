package com.mtzaquia.continuum

import com.mtzaquia.continuum.Continuum.DebugLogLevel.*
import kotlinx.coroutines.*
import kotlinx.coroutines.flow.*
import kotlin.test.*
import kotlin.time.Duration.Companion.milliseconds
import kotlin.time.TestTimeSource

class DiagnosticsTest {
    private suspend fun capture(test: suspend (StateFlow<List<String>>) -> Unit) {
        val lines = MutableStateFlow(emptyList<String>())
        val old = Continuum.sink.getAndSet { message -> lines.update { it + message } }
        try {
            test(lines)
        } finally {
            Continuum.debug = Off
            Continuum.sink.value = old
        }
    }

    @Test fun optionalEventsAreLazyAndCompileOutOfProduction() = scenario {
        capture { lines ->
            var built = 0
            for (level in Continuum.DebugLogLevel.entries) {
                Continuum.debug = level
                Continuum.emit(false) { built++; "normal" }
                Continuum.emit(true) { built++; "trace" }
            }
            assertEquals(if (DIAGNOSTICS) 3 else 0, built)
            assertEquals(if (DIAGNOSTICS) listOf("normal", "normal", "trace") else emptyList(), lines.value)
        }
    }

    @Test fun confirmationAndRollbackFailuresAreRedactedEvenWithDiagnosticsOff() = scenario {
        capture { lines ->
            Continuum.debug = Off
            for (reject in listOf(false, true)) {
                val denied = IllegalStateException("private-endpoint")
                val bucket = Bucket(
                    name = "private-account",
                    local = LocalSource.read({ Availability.Available("private-old") }) {
                        if (it.payload.get() != "private-edit") throw CancellationException("private-store")
                        it.payload
                    },
                    remote = RemoteSource.snapshot { "private-refresh" },
                ) {
                    updateValue({ _, input: String -> input }) {
                        if (reject) throw denied
                        MutationConfirmation.updated("private-saved", returning = "private-receipt")
                    }
                }
                bucket.load()
                if (reject) {
                    assertSame(denied, assertFails { bucket.mutations("private-edit") })
                    assertEquals("private-old", bucket.value.get())
                } else {
                    assertEquals("private-receipt", bucket.mutations("private-edit"))
                    assertEquals("private-saved", bucket.value.get())
                }
                assertNull(bucket.error)
            }
            assertEquals(2, lines.value.size)
            for ((line, kind) in lines.value.zip(listOf("persist-confirmation", "rollback"))) {
                assertContains(line, "[persistence]")
                assertContains(line, "$kind failed")
                assertContains(line, "error=CancellationException")
                assertFalse("private-" in line)
                assertEquals(DIAGNOSTICS, "instance=" in line)
            }
        }
    }

    @Test fun escapesNamesAndRedactsValuesKeysCursorsAndFailureMessages() = scenario {
        capture { lines ->
            Continuum.debug = Trace
            val parts = Partitioned { _: String ->
                Bucket(name = "quoted\"\n\\title", remote = RemoteSource.initial(
                    first = { Page(listOf("private-payload"), "private-cursor") },
                    next = { error("private-failure") },
                ))
            }
            val bucket = parts["private-partition"]
            bucket.load()
            assertFails { bucket.loadNext() }
            val text = lines.value.joinToString()
            assertFalse(text.contains("private-"))
            if (DIAGNOSTICS) {
                assertContains(text, "quoted\\\"\\n\\\\title")
                assertContains(text, "error=IllegalStateException")
                assertContains(text, "stale-after=unlimited")
                assertContains(text, "next-page=true")
            } else assertTrue(lines.value.isEmpty())
        }
    }

    @Test fun freshnessAndPersistenceEventsRespectLevel() = scenario {
        capture { lines ->
            Continuum.debug = Trace
            val time = TestTimeSource()
            val bucket = Bucket(
                remote = RemoteSource.snapshot(1250.milliseconds) { 2 },
                local = LocalSource.read({ Availability.Available(1) }) { it.payload },
            )
            bucket.clock = time
            bucket.load()
            Continuum.debug = Normal
            bucket.load()
            time += 1250.milliseconds
            bucket.load()
            bucket.markStale()
            bucket.load()
            if (DIAGNOSTICS) {
                val text = lines.value.joinToString()
                for (field in listOf("stale-after=1.25s", "freshness=unvalidated", "freshness=fresh",
                    "freshness=stale age=1.25s", "freshness=stale reason=explicit", "published local", "write completed")) assertContains(text, field)
                assertEquals(1, lines.value.count { "write started" in it })
                assertEquals(3, lines.value.count { "completed remote" in it })
            } else assertTrue(lines.value.isEmpty())
        }
    }

    @Test fun joinedAndNestedWorkCanBeTracedToItsRequest() = scenario {
        capture { lines ->
            Continuum.debug = Normal
            val child = Bucket(name = "child", local = LocalSource.memory(3))
            val started = CompletableDeferred<Unit>()
            val finish = CompletableDeferred<Unit>()
            val parent = Bucket(name = "parent", remote = RemoteSource.snapshot {
                child.load()
                started.complete(Unit)
                finish.await()
                child.value.get()
            })
            val first = async { parent.load() }
            started.await()
            val second = async(start = CoroutineStart.UNDISPATCHED) { parent.load() }
            finish.complete(Unit)
            first.await()
            second.await()
            if (DIAGNOSTICS) {
                val requests = lines.value.filter { "requested policy" in it }
                val ids = requests.map { it.substringAfter("[op:").substringBefore("]") }
                assertEquals(3, ids.size)
                assertEquals(ids[0], ids[1])
                assertNotEquals(ids[0], ids[2])
                assertTrue(lines.value.any { "joined active=${ids[0]}" in it })
                assertTrue(lines.value.any { "[op:${ids[0]}] completed remote" in it })
            }
            assertNull(currentCoroutineContext()[OperationId])
        }
    }

    @Test fun configurationIsSharedAcrossWorkers() = scenario {
        try {
            val levels = List(200) { n -> async(Dispatchers.Default) {
                Continuum.debug = if (n % 2 == 0) Normal else Trace
                Continuum.debug
            } }.awaitAll()
            assertTrue(levels.all { it == Trace || it == Normal })
        } finally { Continuum.debug = Off }
    }
}
