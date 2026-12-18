package sample.shared

import com.mtzaquia.continuum.*

@MutationSet
class Changes<in T>(scope: MutationScope<T>) {
    val replace by scope.updateValue { _, next: T -> next }
    val reset = scope.updateValue<Unit> { it, _ -> it }
    val label = "not an operation"
}

@MutationSet
internal class CounterEdits(scope: MutationScope<Int>) {
    val replace = scope.updateValue { _, n: Int -> n }
    internal val increment by scope.updateValue<Unit> { n, _ -> n + 1 }
}

suspend fun exerciseGeneratedCalls() {
    val items = Partitioned { key: Int ->
        Bucket(LocalSource.memory<String?>(key.toString())) { Changes(this) }
    }
    val lengths = Mapped(items) { it?.length }
    val saved: Mutation<String?, Unit> = lengths[1].replace
    saved(null)
    check(items[1].value.get() == null)
    val editor: Mutating<Changes<String?>> = lengths[1]
    editor.replace("abc")
    editor.reset()
    check(lengths[1].value.get() == 3)
    items[1].reset()
    check(!lengths[1].isLoaded)
    check(lengths[2].value.get() == 1)
    items[1].close()
    items[2].close()

    Bucket(LocalSource.memory(0), mutations = ::CounterEdits).use { counter ->
        counter.replace(3)
        counter.increment()
        check(counter.value.get() == 4)
    }
}
