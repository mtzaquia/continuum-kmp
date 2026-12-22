package consumer

import com.mtzaquia.continuum.*
import kotlinx.coroutines.*
import kotlinx.coroutines.flow.*
import java.lang.ref.*

private class Payload(val n: Int)
private fun seeded(): Pair<LocalBucket<Payload>, WeakReference<Payload>> {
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
private fun submit(bucket: Mutating<Mutation<Payload, Unit>>) : WeakReference<Payload> {
    val item = Payload(2)
    runBlocking { bucket.mutate(item); bucket.mutate(Payload(3)) }
    return WeakReference(item)
}
private class Edits(scope: MutationScope<Int>) {
    val replace by scope.updateValue { _, n: Int -> n }
}
private val Mutating<Edits>.replace get() = mutation(Edits::replace)

private fun exerciseBinding(): WeakReference<Source<Int>> {
    fun bind(): Pair<Mutation<Int, Unit>, WeakReference<Source<Int>>> {
        val bucket = Bucket(LocalSource.memory(1), mutations = ::Edits)
        val mapped = Mapped(bucket, Int::toString)
        return mapped.replace to WeakReference(bucket)
    }
    val (replace, owner) = bind()
    System.gc()
    runBlocking { replace(2) }
    check(owner.get()?.value?.get() == 2)
    Reference.reachabilityFence(replace)
    return owner
}
private fun discardedView(original: LocalBucket<Int>): WeakReference<Payload> =
    WeakReference(Mapped(original, ::Payload).value.get())

private fun observeKey(session: MutableStateFlow<Int>): WeakReference<Payload> {
    val seed = Payload(3)
    Bucket(LocalSource.memory(seed), invalidationKey = session)
    return WeakReference(seed)
}

fun main() {
    val session = MutableStateFlow(0)
    expectReleased(observeKey(session))
    session.value++
    runBlocking { withTimeout(5000) { session.subscriptionCount.first { it == 0 } } }
    println("Observed session releases discarded bucket and seed")
    val original = Bucket(LocalSource.memory(1))
    expectReleased(discardedView(original))
    val mapped = Mapped(original, ::Payload)
    val result = WeakReference(mapped.value.get())
    runBlocking { original.reset() }
    expectReleased(result)
    Reference.reachabilityFence(mapped)
    println("Mapped result released on reset without another read")
    val buckets = Partitioned { key: Int -> Bucket(LocalSource.memory(key)) }
    val views = Mapped(buckets, ::Payload)
    val first = WeakReference(views[1].value.get())
    val second = WeakReference(views[2].value.get())
    runBlocking { buckets[1].reset() }
    expectReleased(first)
    check(views[2].value.get() === second.get())
    Reference.reachabilityFence(views)
    println("Reset releases only the selected partition's mapped result")
    expectReleased(exerciseBinding())
    println("Saved mutation retains its bucket until released")
    for (identity in listOf(false, true)) checkLifetime(identity)
}

private fun checkLifetime(mapped: Boolean) {
    val (base, seed) = seeded()
    val bucket = if (mapped) Mapped(base) { it } else base
    check(bucket.value.get() === seed.get())
    runBlocking { bucket.reset() }
    expectReleased(seed)
    check(!bucket.isLoaded)
    Reference.reachabilityFence(bucket)
    println("Original seed released")
    val owner = Bucket(LocalSource.memory(Payload(1))) { updateValue { _, op: Payload -> op } }
    val stream = if (mapped) Mapped(owner) { it } else owner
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
