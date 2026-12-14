package consumer

import com.mtzaquia.continuum.*
import kotlinx.coroutines.*
import kotlinx.coroutines.flow.*
import java.lang.ref.*

private class Payload(val n: Int)
private fun seeded(): Pair<Bucket<Payload, Nothing, LoadingKind.Local>, WeakReference<Payload>> {
    val seed = Payload(1)
    return Bucket(LocalSource.memory(seed)) to WeakReference(seed)
}
private fun expectReleased(ref: WeakReference<*>) {
    repeat(80) {
        System.gc()
        if (ref.refersTo(null)) return
        Thread.sleep(5)
    }
    error("still retained")
}
private fun submit(bucket: Bucket<Payload, Payload, LoadingKind.Local>) : WeakReference<Payload> {
    val item = Payload(2)
    runBlocking { bucket.mutate(item); bucket.mutate(Payload(3)) }
    return WeakReference(item)
}
fun main() {
    val (bucket, seed) = seeded()
    runBlocking { bucket.reset() }
    expectReleased(seed)
    check(!bucket.isLoaded)
    Reference.reachabilityFence(bucket)
    println("Original seed released")
    val stream = Bucket(LocalSource.memory(Payload(1))) { op: Payload -> MutationPlan.update { Availability.Available(op) } }
    val collector = CoroutineScope(Dispatchers.Unconfined).launch { stream.updates.collect { awaitCancellation() } }
    val buffered = submit(stream)
    System.gc()
    check(!buffered.refersTo(null))
    runBlocking { collector.cancelAndJoin() }
    expectReleased(buffered)
    check(stream.value.get().n == 3)
    Reference.reachabilityFence(stream)
    println("Buffer retained until cancellation, then released")
}
