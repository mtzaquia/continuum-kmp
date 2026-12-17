package com.mtzaquia.continuum

/** Successful output survives a failed write of a server confirmation. */
data class MutationResult<out O>(val output: O, val persistenceError: Throwable? = null)

/** A typed operation bound to one bucket and its mutation queue. */
class Mutation<in I, out O> internal constructor(private val run: suspend (I) -> MutationResult<O>) {
    suspend operator fun invoke(input: I): MutationResult<O> = run(input)
}

suspend operator fun <O> Mutation<Unit, O>.invoke() = invoke(Unit)

sealed interface MutationConfirmation<out V, out O> {
    val output: O

    data object Acknowledged : MutationConfirmation<Nothing, Unit> {
        override val output = Unit
    }

    class Updated<V, O> internal constructor(val value: V, override val output: O) : MutationConfirmation<V, O>

    companion object {
        fun <V> updated(value: V) = Updated(value, value)
        fun <V, O> updated(value: V, returning: O) = Updated(value, returning)
    }
}

internal interface MutationExecution<T> {
    suspend fun optimistic(edit: (T) -> Availability<T>?)
    suspend fun confirm(edit: (Availability<T>) -> Availability<T>): Throwable?
    suspend fun acknowledge()
    suspend fun beforeRemote()
    suspend fun reload()
}

/** Build operations once. Each invocation edits the latest snapshot at the front of the queue. */
open class MutationScope<T> internal constructor(private val owner: Bucket<T, *>) {
    internal fun <I, O> bind(action: suspend MutationExecution<T>.(I) -> MutationResult<O>) =
        Mutation<I, O> { input -> owner.submit { action(input) } }

    fun <I> noChange(): Mutation<I, Unit> = bind { MutationResult(Unit) }

    /** Return [Availability.Unavailable] to clear the snapshot. */
    fun <I> update(edit: (T, I) -> Availability<T>): Mutation<I, Unit> = bind { input ->
        optimistic { edit(it, input) }
        MutationResult(Unit)
    }

    /** A nullable result stays available. */
    fun <I> updateValue(edit: (T, I) -> T): Mutation<I, Unit> =
        update { current, input -> Availability.Available(edit(current, input)) }
}

class RemoteMutationScope<T> internal constructor(owner: Bucket<T, *>) : MutationScope<T>(owner) {
    /** Refresh from the first page after success. Refresh errors belong to the snapshot. */
    fun <I, O> remote(operation: suspend (I) -> O): Mutation<I, O> = bind { input ->
        beforeRemote()
        val output = operation(input)
        reload()
        MutationResult(output)
    }

    fun <I, O> update(
        edit: (T, I) -> Availability<T>,
        remote: suspend (I) -> MutationConfirmation<Availability<T>, O>,
    ) = optimisticEdit(remote) { value, input -> Edit(edit(value, input)) { _, response -> response } }

    fun <I, O> updateValue(
        edit: (T, I) -> T,
        remote: suspend (I) -> MutationConfirmation<T, O>,
    ) = optimisticEdit(remote) { value, input ->
        Edit(Availability.Available(edit(value, input))) { _, response -> Availability.Available(response) }
    }
}

fun <ID, Item, I> MutationScope<IdentifiedList<ID, Item>>.updateItem(
    id: (I) -> ID,
    edit: (Item, I) -> Item,
): Mutation<I, Unit> = bind { input ->
    optimistic { items -> items.prepare(id(input)) { edit(it, input) }?.value }
    MutationResult(Unit)
}

fun <ID, Item, I, O> RemoteMutationScope<IdentifiedList<ID, Item>>.updateItem(
    id: (I) -> ID,
    edit: (Item, I) -> Item,
    remote: suspend (I) -> MutationConfirmation<Item, O>,
) = optimisticEdit(remote) { items, input -> items.prepare(id(input)) { edit(it, input) } }

private class Edit<T, V>(val value: Availability<T>, val confirmed: (Availability<T>, V) -> Availability<T>)

private fun <ID, Item> IdentifiedList<ID, Item>.prepare(
    key: ID, edit: (Item) -> Item,
): Edit<IdentifiedList<ID, Item>, Item>? {
    val item = lookup(key).getOrElse { return null }
    val replacement = edit(item)
    val newId = id(replacement)
    return Edit(Availability.Available(replacing(key, replacement))) { stored, response ->
        stored.map { it.replacing(newId, response) }
    }
}

private fun <T, I, V, O> RemoteMutationScope<T>.optimisticEdit(
    remote: suspend (I) -> MutationConfirmation<V, O>,
    prepare: (T, I) -> Edit<T, V>?,
): Mutation<I, O> = bind { input ->
    var edit: Edit<T, V>? = null
    optimistic { prepare(it, input)?.also { change -> edit = change }?.value }
    beforeRemote()
    val outcome = remote(input)
    val change = edit
    val error = if (change == null) null else when (outcome) {
        MutationConfirmation.Acknowledged -> { acknowledge(); null }
        is MutationConfirmation.Updated -> confirm { change.confirmed(it, outcome.value) }
    }
    MutationResult(outcome.output, error)
}
