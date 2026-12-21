package com.mtzaquia.continuum

import kotlinx.coroutines.*
import kotlin.test.*

class MutationThreadTest {
    @Test fun onlyAsyncCallbacksLeaveTheInvokingThread() = bucketScenario {
        val caller = Thread.currentThread()
        val local = LocalSource.read({
            assertNotSame(caller, Thread.currentThread())
            Availability.Available(1)
        }) { change ->
            assertNotSame(caller, Thread.currentThread())
            change.payload
        }
        Bucket(RemoteSource.snapshot { 0 }, local) {
            updateValue({ old, delta: Int ->
                assertSame(caller, Thread.currentThread())
                old + delta
            }) { delta ->
                assertNotSame(caller, Thread.currentThread())
                MutationConfirmation.updated(delta + 10)
            }
        }.use { owner ->
            val bucket = owner.tested(::Mapped)
            val bound = withContext(Dispatchers.Default) { bucket.mutate }
            bucket.load()
            val adapted = bound.mapOutput {
                assertSame(caller, Thread.currentThread())
                it
            }
            assertEquals(12, adapted(2))
            assertEquals(12, bucket.value.get())
        }
    }
}
