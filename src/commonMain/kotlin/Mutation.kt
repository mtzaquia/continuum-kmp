package com.mtzaquia.continuum

import kotlin.properties.ReadOnlyProperty
import kotlin.reflect.KProperty

/** Generate direct calls for this class's mutations when the Continuum Gradle plugin is applied. */
@Target(AnnotationTarget.CLASS)
@Retention(AnnotationRetention.SOURCE)
annotation class MutationSet

/** A bound operation. Synchronous edits use the invoking context, endpoints use Dispatchers.Default. */
class Mutation<in I, out O> internal constructor(
    private val name: String = "mutate",
    private val run: suspend (String, I) -> O,
) {
    suspend operator fun invoke(input: I): O = run(name, input)

    /** Convert the argument before submitting to the original bucket's queue. */
    fun <NewInput> mapInput(transform: (NewInput) -> I): Mutation<NewInput, O> =
        Mutation(name) { label, input -> run(label, transform(input)) }

    /** Convert a successful response independently of the stored snapshot. */
    fun <NewOutput> mapOutput(transform: (O) -> NewOutput): Mutation<I, NewOutput> =
        Mutation(name) { label, input -> transform(run(label, input)) }

    /** Declare a property with `by` to use its name in optional diagnostics. */
    operator fun provideDelegate(thisRef: Any?, property: KProperty<*>): ReadOnlyProperty<Any?, Mutation<I, O>> {
        val bound = if (DIAGNOSTICS) Mutation(property.name.escapedName(), run) else this
        return ReadOnlyProperty { _, _ -> bound }
    }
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
    suspend fun noChange()
    suspend fun optimistic(edit: (T) -> Availability<T>?)
    suspend fun confirm(edit: (Availability<T>) -> Availability<T>)
    suspend fun acknowledge()
    suspend fun <O> endpoint(operation: suspend () -> O): O
    suspend fun reload()
}

/** Build operations once. Each invocation edits the latest snapshot at the front of the queue. */
open class MutationScope<T> internal constructor(private val owner: Bucket<T, *>) {
    internal fun <I, O> bind(action: suspend MutationExecution<T>.(I) -> O) =
        Mutation<I, O> { name, input -> owner.submit(name) { action(input) } }

    fun <I> noChange(): Mutation<I, Unit> = bind { noChange() }

    /** Return [Availability.Unavailable] to clear the snapshot. */
    fun <I> update(edit: (T, I) -> Availability<T>): Mutation<I, Unit> = bind { input ->
        optimistic { edit(it, input) }
    }

    /** A nullable result stays available. */
    fun <I> updateValue(edit: (T, I) -> T): Mutation<I, Unit> =
        update { current, input -> Availability.Available(edit(current, input)) }
}

class RemoteMutationScope<T> internal constructor(owner: Bucket<T, *>) : MutationScope<T>(owner) {
    /** Refresh from the first page after success. Refresh errors belong to the snapshot. */
    fun <I, O> remote(operation: suspend (I) -> O): Mutation<I, O> = bind { input ->
        val output = endpoint { operation(input) }
        reload()
        output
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
    val outcome = endpoint { remote(input) }
    // The endpoint can return an output even if there was no local edit.
    val change = edit ?: return@bind outcome.output
    when (outcome) {
        MutationConfirmation.Acknowledged -> acknowledge()
        is MutationConfirmation.Updated -> confirm { change.confirmed(it, outcome.value) }
    }
    outcome.output
}
