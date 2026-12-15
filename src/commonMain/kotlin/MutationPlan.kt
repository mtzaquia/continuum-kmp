package com.mtzaquia.continuum

sealed interface MutationResult {
    data object Completed : MutationResult
    data class CompletedWithPersistenceFailure(val error: Throwable) : MutationResult
}

sealed interface MutationApplication<out T> {
    data object NoChange : MutationApplication<Nothing>
    data class Update<T>(val value: T) : MutationApplication<T>
}

sealed interface RemoteOutcome<out T> {
    data object Acknowledged : RemoteOutcome<Nothing>
    data class Updated<T>(val value: T) : RemoteOutcome<T>
}

internal interface MutationExecution<T> {
    suspend fun optimistic(edit: (T) -> Availability<T>?)
    suspend fun confirm(edit: (Availability<T>) -> Availability<T>?): MutationResult
    suspend fun acknowledge()
    suspend fun beforeRemote()
}

/** Planning is synchronous. Endpoints run only once the operation reaches the front of the queue. */
class MutationPlan<T> private constructor(internal val run: suspend MutationExecution<T>.() -> MutationResult) {
    companion object {
        fun <T> noChange() = MutationPlan<T> { MutationResult.Completed }

        /** Transform the current value without removing it. A nullable result stays available. */
        fun <T> updateValue(edit: (T) -> T): MutationPlan<T> = update { Availability.Available(edit(it)) }

        /** Apply an optimistic value and let the server acknowledge or replace it. */
        fun <T> updateValue(
            edit: (T) -> T,
            remote: suspend () -> RemoteOutcome<T>,
        ): MutationPlan<T> = optimistic(remote) { current: T ->
            Edit(Availability.Available(edit(current))) { _, response -> Availability.Available(response) }
        }

        /** Use [Availability.Unavailable] to remove the stored value explicitly. */
        fun <T> update(edit: (T) -> Availability<T>) = update(edit, null)

        fun <T> update(
            edit: (T) -> Availability<T>,
            remote: (suspend () -> RemoteOutcome<Availability<T>>)?,
        ) = optimistic(remote) { current: T -> Edit(edit(current)) { _, response -> response } }

        fun <ID, Item> updateItem(id: ID, edit: (Item) -> Item) = updateItem(id, edit, null)

        fun <ID, Item> updateItem(
            id: ID,
            edit: (Item) -> Item,
            remote: (suspend () -> RemoteOutcome<Item>)?,
        ) = optimistic(remote) { items: IdentifiedList<ID, Item> ->
            val item = items.lookup(id).getOrElse { return@optimistic null }
            val replacement = edit(item)
            val newId = items.id(replacement)
            Edit(Availability.Available(items.replacing(id, replacement))) { stored, response ->
                stored.map { it.replacing(newId, response) }
            }
        }

        private class Edit<T, R>(val value: Availability<T>, val confirmed: (Availability<T>, R) -> Availability<T>)

        private fun <T, R> optimistic(
            remote: (suspend () -> RemoteOutcome<R>)?,
            prepare: (T) -> Edit<T, R>?,
        ) = MutationPlan<T> {
            var edit: Edit<T, R>? = null
            optimistic { prepare(it)?.also { change -> edit = change }?.value }
            if (remote == null) return@MutationPlan MutationResult.Completed
            beforeRemote()
            val outcome = remote()
            val change = edit ?: return@MutationPlan MutationResult.Completed
            when (outcome) {
                RemoteOutcome.Acknowledged -> {
                    acknowledge()
                    MutationResult.Completed
                }
                is RemoteOutcome.Updated -> confirm { change.confirmed(it, outcome.value) }
            }
        }

        fun <T> remote(operation: suspend () -> Unit) = MutationPlan<T> {
            beforeRemote()
            operation()
            MutationResult.Completed
        }

        fun <T, R> remote(
            operation: suspend () -> R,
            apply: (T, R) -> MutationApplication<Availability<T>>,
        ) = MutationPlan<T> {
            beforeRemote()
            val result = operation()
            confirm { current ->
                if (current !is Availability.Available) return@confirm null
                when (val change = apply(current.value, result)) {
                    MutationApplication.NoChange -> null
                    is MutationApplication.Update -> change.value
                }
            }
        }

        fun <ID, Item, R> remoteItem(
            id: ID,
            operation: suspend () -> R,
            apply: (Item, R) -> MutationApplication<Item>,
        ): MutationPlan<IdentifiedList<ID, Item>> = remote(operation) { items, result ->
            val item = items.lookup(id).getOrElse { return@remote MutationApplication.NoChange }
            when (val change = apply(item, result)) {
                MutationApplication.NoChange -> MutationApplication.NoChange
                is MutationApplication.Update -> MutationApplication.Update(
                    Availability.Available(items.replacing(id, change.value))
                )
            }
        }
    }
}
